# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build Commands
- Build: `mvn clean package`
- Build without tests: `mvn clean package -DskipTests`
- Run tests: `mvn test`
- Run single test: `mvn test -Dtest=TestClassName` or `mvn test -Dtest=TestClassName#testMethodName`
- Run specific service:
  - Ingestion: `java -Ddp.config=path/to/config.yml -Dlog4j.configurationFile=path/to/log4j2.xml -cp target/dp-service-1.16.0-shaded.jar com.ospreydcs.dp.service.ingest.server.IngestionGrpcServer`
  - Query: `java -Ddp.config=path/to/config.yml -Dlog4j.configurationFile=path/to/log4j2.xml -cp target/dp-service-1.16.0-shaded.jar com.ospreydcs.dp.service.query.server.QueryGrpcServer`
  - Annotation: `java -Ddp.config=path/to/config.yml -Dlog4j.configurationFile=path/to/log4j2.xml -cp target/dp-service-1.16.0-shaded.jar com.ospreydcs.dp.service.annotation.server.AnnotationGrpcServer`

## Architecture Overview
This is a Data Platform service implementation with three main services:
- **Ingestion Service**: Handles data ingestion with high-performance streaming APIs and comprehensive validation
- **Query Service**: Provides time-series data retrieval and metadata queries
- **Annotation Service**: Manages data annotations, datasets, data exports, PV metadata, and machine configurations

### Service Framework Pattern
Each service follows a consistent architecture:
1. **gRPC Server**: Entry point extending `GrpcServerBase`; `main()` is `server.run()` (#293)
2. **Service Implementation**: Implements gRPC service methods, extends protobuf-generated stubs
3. **Handler**: Manages request queue and worker threads, extends `QueueHandlerBase`
4. **Jobs**: Process individual requests asynchronously, extend `HandlerJob`, and implement
   `responseObserver()` so that the worker can end the caller's call if the job throws (#320)
5. **Database Client**: MongoDB interface for persistence operations
6. **Dispatchers**: Send responses back to clients, extend `Dispatcher`

### Key Components by Service
- **Ingestion**: `ingest.server.IngestionGrpcServer` → `ingest.service.IngestionServiceImpl` → `ingest.handler.mongo.MongoIngestionHandler`
- **Query**: `query.server.QueryGrpcServer` → `query.service.QueryServiceImpl` → `query.handler.mongo.MongoQueryHandler`
- **Annotation**: `annotation.server.AnnotationGrpcServer` → `annotation.service.AnnotationServiceImpl` → `annotation.handler.mongo.MongoAnnotationHandler`

### Handler Workers Must Outlive Their Jobs (issue #314)

`QueueHandlerBase`'s workers are long-running `Runnable`s submitted once to a fixed pool. If one
ends, the pool starts a replacement *thread*, but that thread waits on the pool's own empty task
queue, not on `requestQueue`, so it never runs a job. A handler that loses its workers this way
keeps accepting requests and executes none: no error, no log after the first, and `workers.active`
reads idle. Before #314 `executeJob` caught only `Exception`, so every `Error` out of a job cost a
worker permanently. The invariants:

- **The worker loop catches `Throwable`, around the poll as well as the job.** Do not narrow it,
  and do not move work a job can make fail (attribute building, telemetry) outside that catch.
  **The handler that catch calls must never throw** either: reporting runs arbitrary
  `toString()` code and allocates, and before the PR #318 review a throw while logging escaped
  `run()` and ended the worker anyway. Every reporting step in `handleWorkerThrowable()` is under
  its own `catch (Throwable)`; a fatal error raised while reporting goes to the exit hook, and the
  fatal path calls the hook from a `finally`.
- **A fatal error halts the process; it is not survived.** `QueueHandlerBase.isFatal()` is any
  `VirtualMachineError` except `StackOverflowError`. An `OutOfMemoryError` is not local to the
  thread that reports it (the incident's also killed the Mongo driver's cluster monitor), so the
  process exits with status 3, the status `-XX:+ExitOnOutOfMemoryError` uses, and the supervisor
  restarts it. This is the #254 rule: a service that cannot do its job must not appear to serve.
- **`Runtime.halt()`, not `System.exit()`.** `exit` runs the shutdown hooks, and `fini()` waits for
  every worker, one of which is the caller. The halt is in a `finally` after the log call so a
  second OOM while logging cannot prevent it. `exitOnFatalError()` is overridable for the test
  only.
- **The JVM flag is the primary defense; the worker exit is the backstop.** The image sets
  `-XX:+ExitOnOutOfMemoryError` through `ENV JAVA_TOOL_OPTIONS`, not the `ENTRYPOINT`, because
  three services are started by overriding the command. The flag exits at the moment the JVM
  *raises* an OOM, on any thread, before any catch runs — so in the image a heap exhaustion never
  reaches the worker catch at all, and no `catch (Exception)` anywhere can mask it. What the flag
  does not cover is an `OutOfMemoryError` *constructed in Java code* (e.g. "Required array length
  too large" from JDK array growth): that is an ordinary throw, and on a worker only the
  `isFatal()` exit ends the process. The worker exit also covers a launch without the flag, which
  is how the reporter ran at the time of the incident. **A Java-constructed OOM off the worker
  threads is covered by neither, and for gRPC direct memory that is acceptable.** Direct buffer
  exhaustion ("Cannot reserve ... direct buffer memory") is thrown by `java.nio`, so the flag does
  not fire. Measured on this classpath (grpc-netty-shaded 1.65.1, JDK 21, flag set,
  `-XX:MaxDirectMemorySize=16m`): outbound, the error is thrown from `onNext` on the calling
  thread, which here is a handler worker, so the `isFatal()` exit halts; inbound, it is raised on
  a transport thread, gRPC logs "Transport failed" and closes that one connection, the client gets
  `UNAVAILABLE` naming the cause, and the process continues with the memory released. gRPC catches
  the inbound error itself, so a default uncaught-exception handler would not see it; do not add
  one for this. Not measured: the MongoDB driver's threads.
- **Without the flag, an OOM can be masked before it reaches the worker, and the code does not
  try to prevent that everywhere.** The JVM reuses one pre-allocated OOM instance once its
  backtrace-carrying ones are spent, so a try-with-resources `close()` can rethrow the object
  already propagating; the implicit `addSuppressed(self)` then throws `IllegalArgumentException`
  ("Self-suppression not permitted", with the OOM as its cause), and any `catch (Exception)` or
  `catch (RuntimeException)` on the way turns that into an error response. About ten cursor sites
  still use try-with-resources (the V2 bucket dispatchers, the `pvStats` and sample-status reads in
  `MongoSyncQueryClient`, others), and converting them would not close the gap, since every catch
  that turns an exception into a response does the same. `AbstractQuerySamplesDispatcher.closeQuietly()`
  exists for **diagnosis**: on the samples retrieval, the path of the incident, the error response and
  log name the real cause instead of the self-suppression. Do not read it as the mechanism that
  guarantees an exit; that is the flag.
- **A query job's catch classifies `Error` as well as `RuntimeException`.** `QueryV2Job`,
  `QueryDataJob` and `QueryTableJob` catch `RuntimeException | Error` to call
  `markFailedWithException()` before `complete()`. Once the worker survives a non-fatal `Error`,
  the same one can recur on every request, and a `RuntimeException`-only catch recorded each as a
  success.

The handler registers no JVM shutdown hook of its own; `GrpcServerBase.stopServer()` stops it,
after the server has drained (#293, see Startup: Bind First, Initialize in the Background).

`QueueHandlerBaseWorkerSurvivalTest` pins the survival (including a throw while reporting) and
the classification; `testErrorRethrownByCursorCloseIsNotMaskedAsSelfSuppression` pins the close;
`QueryJobThrowableClassificationTest` pins the job outcome.

### A Job That Throws Is Answered with a Status (issue #320)

Surviving a throwable keeps the worker; it does not tell the caller. Until #320 the caller's call
stayed open until the client's own timeout (60 s in the Java client), and this file records that
hang being fixed one site at a time. Now the worker, after a non-fatal throwable, ends the call
with the gRPC status `INTERNAL` (`JobFailureResponder`, `common/handler`). The invariants:

- **A status, not the method's error response.** `Dispatcher` is an empty class and every method's
  error response is a different generated type, so a per-method answer is one implementation per
  job class plus answered-already state in each dispatcher. A status is one piece of code for
  every job type. `ReadinessGate` (#293) is the precedent. **This is the floor, not the
  mechanism**: a job that can classify its failure still catches it and sends its method's
  `ExceptionalResult`, and every catch this file asks for elsewhere (the `cursor()` catches,
  `SampleRowMerger`'s wrapping, `ExportDataJobBase`'s two) stays. An escape is now an
  unclassified `INTERNAL` naming the job and the throwable, which is still worse than the
  method's own error or reject.
- **The call records whether it was answered.** Measured on grpc 1.65.1: `onError()` on a call
  the job already completed throws `IllegalStateException` and reaches no client; after `onNext()`
  without `onCompleted()` it ends the call with the status; on a cancelled call it returns
  normally, with or without a cancel handler, unlike `onNext()` (#326). So there is no
  answered-already flag and no cancellation check. `JobFailureResponderTest` pins each row
  against a Netty server.
- **`HandlerJob.responseObserver()` is abstract on purpose.** A job type does not compile until
  its author has said where its caller is. A default of null would make the safety net opt-in.
  Null is right only for `IngestDataJob`, whose caller was acknowledged on enqueue.
- **`releaseOnFailure()` runs before the status and must not close the call.** It releases what
  the handler registered before it enqueued the job. For the three subscription jobs that is the
  monitor, through `shutdownWithoutCompleting()`: `requestShutdown()` would complete the call
  with OK and the client would see a subscription that ended normally. The order is for the
  flag. Every send on a monitor is gated on its `shutdownRequested`, so setting it first means
  no publisher starts a send on a call the status has closed; in the other order an unrelated
  `IngestDataJob` publishing to that monitor throws `IllegalStateException`. Both shutdowns
  share one compare-and-set, so a later `requestShutdown()` does not complete a closed call.
  The managers' `terminateMonitorWithoutCompleting()` shuts the monitor down **before** testing
  the manager's own `shutdownRequested`, which `SourceMonitorManager.terminateMonitor()` returns
  early on. For `QueryDataJob` the hook closes the `queryDataBidiStream` dispatcher's cursor:
  that cursor is otherwise closed from the request observer's callbacks, and a call the server
  ends does not reach them (measured, `testServerSideCloseOfABidiCallDoesNotReachTheRequestObserver`).
- **A fatal error is not answered.** The process halts; an `onError()` first would allocate on an
  exhausted heap and delay it.
- **Nothing in the worker's catch may throw**, as before. The release hook, the description and
  `onError()` are each under their own `catch (Throwable)`, and a non-fatal throw from one does
  not stop the next: a release that throws is logged and the status is still sent.
- **The description is bounded in bytes of UTF-8, not characters** (`MAX_DESCRIPTION_UTF8_BYTES`,
  1,024). gRPC percent-encodes it in the `grpc-message` trailer, three bytes for each byte
  outside printable ASCII, and a client refuses trailers over its metadata limit (8 KiB in
  grpc-java). Measured: an oversized description, and equally 1,024 euro signs, reaches the
  client as `INTERNAL: RST_STREAM closed stream. HTTP/2 error code: PROTOCOL_ERROR`, with
  nothing of what failed. It passes through `SecretRedactor`, whose userinfo pattern is greedy
  and can redact more of a free-form message than the credentials; that is the safe direction.
- **A discarded job gets the same two steps, with `UNAVAILABLE`.** `enqueueJob()` on an interrupt
  calls `discarded()`, `releaseOnFailure()` and the responder, in that order, each step under
  `catch (Throwable)` as on the worker, with a fatal error going to the exit hook. It happens
  only during shutdown, so the request was never attempted and a retry is correct.
- **A throw while handling one `subscribeDataEvent` message ends the subscription.** Before, the
  message was dropped and the subscription went on with a gap the client could not see.
- **An error on the internal `subscribeData` stream releases the acknowledgment wait.**
  `EventMonitorSubscribeDataResponseObserver.onError()` and `onCompleted()` record the error and
  count `ackLatch` down. Only `onNext()` did, so a stream that ended before its first response
  (the readiness gate's `UNAVAILABLE`, or since #320 a failed `SubscribeDataJob`) held an
  ingestion-stream worker for a minute. **While that wait is pending they enqueue no error job,
  and neither does `onNext()` for a first response that is an exceptional result** (the
  ingestion service's reject for a PV it does not hold, the usual failure): the waiting
  `SubscribeDataEventJob` sends the reject and is the only reporter. With both, two workers
  passed the monitor's send gate together and the subscriber got a reject and an error for one
  failure (PR #341 reviews; measured at 29 of 30 rejected subscriptions). All three callbacks go
  through `releaseAckWaitIfPending()`; a new way for that stream to fail before its first
  response owes the same. After the first response nobody is waiting and the job is enqueued as
  before. **Both tests of this depend on a worker being idle to take the second reporter's
  job**: `testSubscriptionWhoseInternalCallFailsIsRejectedPromptly` failed on every run made by
  itself and passed with its class, and `testSubscriptionWhoseInternalCallIsRejectedIsToldOnce`
  passed without the fix until its subscriptions were started one at a time. Run a new test of
  a race both ways, and with the fix removed.
- **No new metric.** In a deployed service these are `grpc_status="INTERNAL"` on gRPC's own
  server metrics (`doc/metrics.md`). The query jobs still mark `dp.outcome=error` before they
  rethrow, once.

**The subscription observers have several writers, and this does not fix that.**
`SourceMonitor.publishDataBucket()` runs on every ingestion worker with no lock, an
`EventMonitor` sends from several workers and its flush thread, and `safeToSendResponse()` is a
check followed by an act. A send that passed the check before the flag was set can still reach a
closed call. Serializing the sends with the shutdown is osprey-dcs/dp-service#340.

The teardown of an `EventMonitor` waits up to 5 s on each of two schedulers, so its status can be
delayed by that much; they are normally idle.

Tests: `JobFailureResponderTest` (the call states, the description, the two measurements),
`QueueHandlerBaseWorkerSurvivalTest` (order, a release or an `onError()` that throws, fatal,
discard), `JobFailureThroughHandlersTest` (each real handler over a client that throws),
`EventMonitorFailureTest` and `SourceMonitorFailureTest` (the monitors).

## Multi-Project Structure
The Data Platform consists of two related projects:
- **dp-grpc** (`~/dp.fork/dp-java/dp-grpc`): Contains protobuf definitions for all service APIs
- **dp-service** (this project): Java implementations of the services defined in dp-grpc

### gRPC API Evolution
When modifying gRPC APIs:
1. Update protobuf files in `dp-grpc/src/main/proto/`
2. Regenerate Java classes: `mvn clean compile` in dp-grpc
3. Update service implementations in dp-service to match new protobuf signatures
4. Update validation logic in `IngestionValidationUtility` for new column types
5. Follow systematic renaming pattern: Service → Handler → Jobs → Dispatchers → Tests

## Ticket Planning Workflow

A ticket large enough to need a plan gets a **version-controlled plan** at
`plan/tickets/<issue>/plan.md`, and **the plan goes up in its own PR, reviewed and merged before
implementation starts** (convention changed 2026-11-25, first used for #292; before that the plan
was committed alongside the implementation, where it could only be reviewed after the fact). The
implementation follows in a separate PR on a new branch.

- **Plan PR:** contains the plan and nothing else. Its description lists the decisions that most
  need the reviewer's attention and any open risk. Do not start the implementation until it is
  merged.
- **Minor tickets** need no plan: one PR, with the reasoning in its description.
- **A plan and its implementation in one PR is the exception**, for a ticket in the gray area
  between the two. Ask before choosing it; do not default to it.
- If the implementation departs from the merged plan, update the plan in the implementation PR and
  say so in that PR's description.

The same pattern applies in every Data Platform repo (dp-grpc, dp-service, dp-desktop-app,
dp-python-lib, data-platform), not only this one. When working in a repo whose CLAUDE.md does not
yet say so, follow it anyway and add it there.

Plans are version-controlled, not kept in the gitignored `.dev/plan/issue-<n>/` directory of the
older convention — plans there were invisible to reviewers, to CI, and to anyone working from a
fresh clone. `.dev/` remains in `.gitignore` and still holds scratch material; do not add new
ticket plans there.

Scratch and draft material stays outside the repo, under `~/dp/dev/tickets/dp-service/<issue>/`.
The distinction is intent, not format: a draft being iterated on is scratch; the plan the
implementation will be reviewed against belongs under `plan/tickets/`.

**Triage before planning.** Verify the ticket's stated premises against the code before writing the
plan — several tickets in this repo have been filed on a claim that turned out not to hold (see
#243's triage of #245, where "these two methods already behave this way" was wrong for all three
methods, changing the scope of both tickets). Where triage contradicts the ticket, update the issue
description and say so explicitly in the plan's Background section rather than silently planning
around it.

**Plan structure** (see `plan/tickets/243/plan.md` for a worked example):

- **Overview** — what the ticket delivers, and for whom.
- **Background / triage findings** — verified facts with `file:line` references, especially anything
  that contradicts the issue as filed.
- **Design decisions** — the choices a reviewer would otherwise have to reverse-engineer, each with
  its rationale and the alternative that was rejected.
- **Implementation tasks** — per file, concrete enough to execute without re-deriving the design.
- **Out of scope** — with a pointer to the ticket that owns each excluded item.
- **Dependencies and sequencing** — what blocks on what, and explicitly what does *not*.

Record findings that outlive the ticket in CLAUDE.md rather than leaving them only in the plan: a
plan documents one change, CLAUDE.md documents the invariant it established.

## MongoDB Collections
- **buckets**: Time-series data storage (main data collection with embedded protobuf serialization)
- **providers**: Registered data providers
- **requestStatus**: Ingestion request tracking
- **dataSets**: Annotation dataset definitions (contains DataBlockDocuments for time ranges and PV names)
- **annotations**: Data annotations (references dataSets and optionally calculations)
- **calculations**: Associated calculation results (embedded CalculationsDataFrameDocuments)
- **pvMetadata**: PV metadata records (pvName unique index, aliases index; tags, attributes, description, modifiedBy, createdAt, updatedAt)
- **configurations**: Machine configuration records (configurationName unique index, category index; tags, attributes, description, modifiedBy, createdAt, updatedAt)
- **configurationActivations**: Time-bounded activations of configurations (clientActivationId unique sparse index; configurationName, internalCategory, startTime, endTime indexes; tags, attributes, description, modifiedBy, createdAt, updatedAt)
- **pvStats**: Per-PV ingestion statistics (issue #232), one document per PV keyed by name as `_id`; today `maxBucketSpanSeconds`, the largest `lastTime.seconds - firstTime.seconds` ever ingested for the PV, written by the ingestion service and read per query to set the bucket overlap filter's `firstTime` lower bound (see Per-PV Bucket Span Bound). Default `_id` index only; further per-PV statistics (#201) belong on the same document
- **serviceMetadata**: Service-level markers, currently the `schemaVersion` document recording the applied schema version, its audit list, and the in-progress migration claim (see Schema Migration below)
- **sampleStatusBuckets**: Sample status storage (SampleStatusBucketDocument: pvName/domain/layer identity, embedded DataTimestampsDocument, firstTimeNanos/lastTimeNanos epoch-nanos scalars, statusCodes/confidence/reasons arrays, source/modifiedBy/updatedTime; indexes on (pvName, domain, layer, firstTimeNanos) and (domain, layer, firstTimeNanos))

### Document Embedding Pattern
MongoDB documents use embedded protobuf serialization:
- `BucketDocument` contains embedded `DataTimestampsDocument` and `DataColumnDocument`
- `CalculationsDocument` contains embedded `CalculationsDataFrameDocument` list
- `DataSetDocument` contains embedded `DataBlockDocument` list
- Protobuf objects serialized to `bytes` field, with convenience fields for queries

### Column Document Class Hierarchy
Ingestion buckets and calculations frames (the latter as of #248 Phase 4) share a class hierarchy for MongoDB column document storage:

**Base Classes:**
- **`ColumnDocumentBase`**: Abstract base with `name` and `columnMetadata` fields
- **`ScalarColumnDocumentBase<T>`**: Generic base for scalar columns; holds `List<T> values`
- **`ArrayColumnDocumentBase`**: Base for array columns; binary little-endian serialization
- **`BinaryColumnDocumentBase`**: Base for binary columns (struct, image, serialized data)

**Column Types (all implemented ✅):**
- Scalar: `DoubleColumnDocument`, `FloatColumnDocument`, `Int64ColumnDocument`, `Int32ColumnDocument`, `BoolColumnDocument`, `StringColumnDocument`, `EnumColumnDocument`
- Array: `DoubleArrayColumnDocument`, `FloatArrayColumnDocument`, `Int32ArrayColumnDocument`, `Int64ArrayColumnDocument`, `BoolArrayColumnDocument`
- Binary: `StructColumnDocument` (schemaId), `ImageColumnDocument` (ImageDescriptor), `SerializedDataColumnDocument` (encoding)
- Legacy: `DataColumnDocument` (maintain for backward compatibility)

Each class uses `@BsonDiscriminator(key = "_t", value = "columnType")` and must be registered in `MongoClientBase.getPojoCodecRegistry()`.

**MongoDB POJO Codec Warning:** The codec silently skips any field missing a getter or setter — `insertMany` succeeds but the field is not written. Every instance variable on every registered BSON class must have both getter and setter.

### Column-Level Metadata
All 16 column proto types carry an optional `metadata` field (`ColumnMetadata` with `ColumnProvenance`, tags, and attributes). The ingestion service stores this as `columnMetadata` on `ColumnDocumentBase`. `ColumnDocumentBase.applyMetadataToProto()` restores it on round-trip via reflection. Validation limits: provenance fields ≤ 256 chars; ≤ 20 tags/attributes each ≤ 256 chars. The limits live in the shared `ColumnMetadataValidationUtility` (`common/handler`), parameterized on the request field path; `IngestionValidationUtility` delegates to it, and any new save path accepting `ColumnMetadata` must too.

Provenance `derivedFrom` links (#248 Phase 4, D29) are **stored as supplied**: `ColumnSourceDocument` (pvName oneof arm, or embedded `CalculationsColumnDocument`; optional timeRange as begin/end `TimestampDocument`s) round-trips the proto exactly, including a pvName arm set to the empty string (dispatch is on the oneof case, not field emptiness). No existence checks and no ObjectId parse of `calculationsId` — links may point at records not yet created and may dangle; only the shared length limits apply. Storing them on the document is also what keeps the legacy `DataColumnDocument` read path lossless: `applyMetadataToProto()` overwrites the complete in-bytes metadata with the document version, so any provenance field missing from the document silently vanishes on every `toProtobufColumn()` read.

### Calculations Typed Columns (issue #248 Phase 4)

`CalculationsDataFrameDocument.dataColumns` is the polymorphic `List<ColumnDocumentBase>` (D25),
under the original BSON field name and matching the `BucketDocument.dataColumn` pattern: every
post-1.13 stored document reads unchanged, and the `_t` discriminator round-trips the concrete
type. Columns enter through the shared `ColumnDocumentUtility.fromDataFrame()` dispatch and are
restored to their typed `DataFrame` repeated fields by `addColumnToDataFrame()`. A consumer that
needs the legacy `DataColumn` view must narrow — `ScalarColumnDocumentBase`/`DataColumnDocument`
via `toDataColumn()`, anything else `NonScalarColumnException` (see Export Framework Architecture
for how that is classified).

**Adding `@BsonDiscriminator` to a class with instances already stored embedded requires a
migration stamping the stored copies.** The POJO codec writes `_t` even when the declared field
type is concrete, but a stored entry *without* `_t` decodes only under a concrete declared type —
under an abstract one it throws `CodecConfigurationException`, which on the query path reads as
silently empty results, not an error. Schema migration v4 (`V4StampColumnDiscriminators`) stamps
`_t: "dataColumn"` on discriminator-less legacy columns in `buckets` and `calculations` alike —
the migration #173 should have shipped. Idempotent by construction (both `updateMany` filters
test for the absent key), and a one-time full scan of `buckets`; the startup choreography while
it runs (other services time out the five-minute claim wait and rely on supervisor restart) is
documented in `doc/runbooks/schema-migration.md`.

`validateSaveAnnotationRequest` validates the full frame shape (D28): every column of every type
needs a non-blank name, non-empty values, and a value count equal to the frame's timestamp count
(array columns: timestamp count × dims product; `SerializedDataColumn` entries carry no countable
values and get name/metadata checks only). Column names are unique across all column types within
a frame, frame names unique within the Calculations object — both are addressing keys for
`CalculationsSpec`, tabular "frameName/columnName" column naming, and provenance links. The count
check is what closes the finding-5 export hang (an out-of-range read escaping unchecked in the
worker thread left the export stream hanging with no response); do not exempt a new column type
from it. Column metadata is validated through the shared `ColumnMetadataValidationUtility` like
every other save path, and column *values* against the shared `ColumnValueLimits` caps (string
values ≤ 256 chars, array dims product ≤ 10M elements, image ≤ 50MB, struct ≤ 1MB) — one contract
with ingestion, so a payload ingestion would reject cannot be stored through saveAnnotation.
Ingestion's identity-field requirements (enumId, schemaId, imageDescriptor, serialized encoding)
deliberately remain ingestion-only: calculations columns are not PV channels.

## Systematic Process for Adding New Protobuf Column Types

Seven steps for adding a new column type end-to-end:
1. **Create Document Class** — choose base class (Scalar/Array/Binary), add `@BsonDiscriminator`, implement abstract methods, add static factory method, check `hasMetadata()` and call `setColumnMetadata()` in factory
2. **Update Column Dispatch** — add a branch in `ColumnDocumentUtility.fromDataFrame()`, the shared dispatch every path that stores DataFrame columns flows through (`BucketDocument.generateBucketsFromRequest()` and, as of #248 Phase 4, calculations frames); do not add a per-path dispatch
3. **Register POJO Class** — add to `MongoClientBase.getPojoCodecRegistry()`
4. **Data Subscription** — add case in `SourceMonitorManager.publishDataSubscriptions()`
5. **Event Subscription** — update `ColumnTriggerUtility` and `DataBuffer` (scalar only; array/binary are targets only)
6. **Test Framework** — add field to `IngestionTestBase.IngestionRequestParams`, update `buildIngestionRequest()` and `GrpcIntegrationIngestionServiceWrapper.verifyIngestionRequestHandling()`, and add the type's case to `AnnotationTestBase.parseColumnByEncoding()` (HDF5 export verification)
7. **Integration Test** — create `<ColumnType>IT`; scalar: single-PV pattern; array/binary: dual-PV pattern (scalar trigger + array/binary target)

**Known Technical Debt:** `createColumnBuilder()` and `addAllValuesToBuilder()` are defined at `ColumnDocumentBase` level but only apply to scalars. Future refactoring should move them to `ScalarColumnDocumentBase`.

## Export Framework Architecture
The Annotation Service includes a format-specific export framework:
- **Base Classes**: `ExportDataJobBase` → `ExportDataJobAbstractTabular` → `ExportDataJobCsv`, `ExportDataJobExcel`, `ExportDataJobHdf5`
- **Scalar Columns**: Support all formats (CSV, Excel, HDF5) via `toDataColumn()` conversion
- **Array/Binary Columns**: HDF5 only — cannot convert to legacy DataColumn for tabular formats (dataset PVs and calculations columns alike; tabular requests containing them are rejected, see below)
- **Excel**: `DataExportXlsxFile` uses `XSSFWorkbook` (non-streaming); suitable for ~50K–100K rows
- **Import**: `DataImportUtility.importXlsxData()` in `com.ospreydcs.dp.client.utility`

### Export Classification and Typed Columns (issue #248 Phase 4)

- **Client mistakes are rejections (D30), carried on `ExportDataStatus`.** The nested record
  follows the #235 wrapper convention — `isReject` implies `isError`, enforced by its compact
  constructor; `reject(...)` is the only way to build a rejection, and the two-arg constructor
  remains the legacy non-reject form for existing call sites. `execute()` routes `isReject` to
  `ExportDataDispatcher.handleReject()` → `RESULT_STATUS_REJECT`, logged at debug. Rejected: a
  malformed or not-found `dataSetId`/`calculationsId`, a `dataFrameColumns` filter naming a frame
  or column the calculations object lacks, and non-scalar content in a tabular export. Errors
  stay errors: lookup `DpException` (outage), file I/O, the export size limit — and "data block
  query returned no data" stays an error (pre-existing, deliberately not reclassified).
- **Tabular non-scalar content must surface as the reject, never a hang (D33).**
  `ExportDataJobAbstractTabular` catches `NonScalarColumnException` ahead of `DpException` on
  both the dataset-bucket and calculations paths, phrasing "…export to HDF5 instead"; for a
  calculations column the exception's pvName slot carries "frameName/columnName". Independently,
  `ExportDataJobBase.execute()` wraps `exportData_()` in a `RuntimeException` catch dispatched as
  an error — a column stored before D28's count validation can still throw unchecked during
  assembly, and an escaped exception reached `QueueHandlerBase`'s worker, hanging the caller's
  stream. Since #320 an escape ends the call with an unclassified `INTERNAL`; the catch is what
  keeps it the method's own error response.
- **HDF5 calculations columns are self-describing (D32).** `writeCalculations` writes each
  column's protobuf bytes plus a `dataColumnEncoding` tag (`"proto:" + <proto message simple
  name>`), the scheme bucket data has always used. Files from earlier builds carry no tag on
  calculations columns and are implicitly DataColumn-encoded — a point-in-time artifact, not a
  compatibility mechanism. `AnnotationTestBase.parseColumnByEncoding()` is the single tag→parser
  dispatch for both the bucket and calculations HDF5 verifiers; a new column type needs a case
  added there (Systematic Process step 6).
- **Inline `dataBlocks` are an export source (D31)**: validated like `saveDataSet` blocks,
  appended after any stored dataset's blocks into one effective, never-persisted
  `DataSetDocument`. At least one of `dataSetId`/`dataBlocks`/`calculationsSpec` is required; an
  inline-only export's output file is keyed by a generated ObjectId.

## Annotation Service CRUD API Pattern

This section documents the standard pattern for implementing new CRUD APIs on the Annotation Service. `PvMetadataIT` and `ConfigurationIT` are the reference implementations.

### Full Implementation Pipeline

```
AnnotationServiceImpl (gRPC stub override)
  → validates request fields
  → calls AnnotationHandlerInterface method
  → MongoAnnotationHandler (enqueues job)
  → XxxJob.execute() (validates, queries/mutates MongoDB, dispatches result)
  → MongoAnnotationClientInterface / MongoSyncAnnotationClient (MongoDB operations)
  → XxxDispatcher (sends gRPC response to StreamObserver)
```

**Stub methods** skip the queue: `AnnotationServiceImpl` responds immediately with `RESULT_STATUS_ERROR` "not yet implemented".

### Step-by-Step: Adding a New API Method

**Step 1 — BSON Document Class** (`common/bson/<entity>/XxxDocument.java`)
- Extend `DpBsonDocumentBase` for entities with tags, attributes, createdAt, updatedAt
- Every field must have both getter and setter (POJO codec silent-drop pitfall)
- Add static factory `fromSaveXxxRequest()` and conversion method `toXxx()`
- Register in `MongoClientBase.getPojoCodecRegistry()`; embedded helper classes before parent

**Step 2 — MongoDB Collection** (`MongoClientBase.java` and `BsonConstants.java`)
- Add `COLLECTION_NAME_XXX` constant to `MongoClientBase`
- Add `BSON_KEY_XXX_*` constants to `BsonConstants`
- In `MongoSyncAnnotationClient.init()`, call `createIndex()` for key fields (idempotent)

**Step 3 — MongoClient interface and implementation**
- Add signatures to `MongoAnnotationClientInterface`
- Implement in `MongoSyncAnnotationClient`
- Add no-op stubs to `MongoAsyncAnnotationClient`

**Step 4 — Dispatcher** (`annotation/handler/mongo/dispatch/XxxDispatcher.java`)
- Extend `Dispatcher`; implement `handleValidationError()`, `handleError()`, `handleResult()`
- Not-found on get/delete → `RESULT_STATUS_REJECT` (not error)

**Step 5 — Job** (`annotation/handler/mongo/job/XxxJob.java`)
- Extend `HandlerJob`; validation in `execute()` (fail-fast), then mongoClient call, then dispatch
- Implement `responseObserver()`, returning the request's observer (#320; see A Job That Throws Is
  Answered with a Status)

**Step 6 — Handler** (`annotation/handler/mongo/MongoAnnotationHandler.java`)
- Add method to `AnnotationHandlerInterface`; implement in `MongoAnnotationHandler` using `executeJob(job)`

**Step 7 — Service Implementation** (`annotation/service/AnnotationServiceImpl.java`)
- Add static `sendXxxResponseReject/Error/Success()` helpers
- Override gRPC stub method; validate, then delegate to handler

### BSON Document Base Class: `DpBsonDocumentBase`

Documents that need tags, attributes, or managed timestamps extend `DpBsonDocumentBase`:
- Inherited: `List<String> tags`, `Map<String,String> attributes`, `Instant createdAt`, `Instant updatedAt`
- **Attributes**: use `AttributesUtility.attributeMapFromList()` / `attributeListFromMap()` to convert to/from proto `List<Attribute>`
- **Timestamps**: use `TimestampUtility.getTimestampFromInstant()` when building proto responses

### Standard Conventions

**Tag normalization:** Lowercase, deduplicated, sorted on save — the shared helper is
`DpBsonDocumentBase.normalizedTags()`, and as of the #248 Phase 2 review fixes every tagged
entity's `fromSaveRequest` factory calls it (pvMetadata, configuration, configurationActivation,
dataSet, annotation — the first three previously carried inline copies, which is exactly the drift
a shared helper exists to prevent). Lowercasing is `Locale.ROOT`: the default-locale overload folds
case differently under some locales (Turkish dotless i), making the stored form — and what a
`TagsCriterion` value can match — depend on the server JVM's locale. Annotations previously stored
tags as-given, so schema migration v2 (`V2NormalizeAnnotationTags`) normalizes stored annotation
tags, lowercasing the same way — without it, a stored mixed-case tag is unreachable by any
normalized `TagsCriterion` value, a #197-class silent wrong answer. Any new save path for a tagged
entity must normalize through the shared helper, and any diff/verify helper must compare against
the normalized form.

**Upsert with `createdAt` preservation:** On first save, set `createdAt = Instant.now()`. On update, preserve `createdAt` and set `updatedAt = Instant.now()`.

**Not-found → RESULT_STATUS_REJECT:** Get/delete that finds no record returns `RESULT_STATUS_REJECT`, not error.

**Stub methods → immediate RESULT_STATUS_ERROR:** Respond in `AnnotationServiceImpl` with "not yet implemented"; no job enqueued.

**Validation in Job.execute():** Call `dispatcher.handleValidationError(new ResultStatus(true, "message"))` and return early for each violation.

**Result wrapper classes:**
- `MongoSaveResult` — document identifier, plus `isError`/`isReject` state
- `MongoDeleteResult` — deleted document identifier, plus `isError`/`isReject` state
- `MongoCountResult` — affected-item count, plus `isError`/`isReject` state
- `PvMetadataQueryResult` — `List<PvMetadataDocument>` and `String nextPageToken`
- `ConfigurationQueryResult` — `List<ConfigurationDocument>` and `String nextPageToken`
- `ConfigurationActivationQueryResult` — `List<ConfigurationActivationDocument>` and `String nextPageToken`
- `DataSetQueryResult` — `List<DataSetDocument>` and `String nextPageToken`
- `AnnotationQueryResult` — `List<AnnotationDocument>` and `String nextPageToken`

### Reject vs. Error in the Mongo Client (issue #235)

A failure detected *inside* the Mongo client must be classified, not just flagged. The three result
wrappers above carry both `isError` and `isReject`, and the `Save*`/`Delete*` dispatchers route
`isReject` to `sendXxxResponseReject` ahead of the `isError` branch.

- **Reject** — the request violated a business rule: a referenced entity does not exist, or a
  constraint would be broken. Retrying the identical request is pointless, and the condition is a
  correctable mistake the caller may want to surface to a user. Build with
  `MongoSaveResult.reject(...)` / `MongoDeleteResult.reject(...)` / `MongoCountResult.reject(...)`,
  and log at `debug` — a client mistake is not a service error.
- **Error** — the service failed to handle an otherwise valid request: a `MongoException`, an
  unacknowledged write, an unexpected null id. A retry may succeed. Build with the matching
  `error(...)` factory and log at `error` with the exception object.

`isReject` implies `isError`, so callers reading only `isError` still see every failure. That
invariant is enforced by construction, not by convention: the constructor that sets `isReject` is
private on all three wrappers, so `isReject=true, isError=false` cannot be built. The public
constructor is the legacy non-reject form, retained for the ~50 untouched call sites.

Adding a business rule on these paths without the `reject(...)` factory silently reproduces the
original bug — the failure reads like a rejection but arrives as `RESULT_STATUS_ERROR`.

`MongoDeleteResult` carries two different not-found outcomes and they are not interchangeable: a
delete that simply matched nothing returns `isError=false` with a null `deletedIdentifier` (the
dispatcher converts that to a rejection), while a delete blocked by a business rule uses
`reject(...)`. `deleteConfiguration` uses both. The field is named `deletedIdentifier` rather than
`deletedPvName` because the same wrapper serves configuration and activation deletes.

**Do not classify "not found" by a helper that swallows exceptions.** `findDataSet()`/`findAnnotation()`
return null for both "absent" and "query failed", so a Mongo outage is indistinguishable from a
genuine not-found. `saveDataSet`/`saveAnnotation` therefore use the private `lookupDataSet()`/
`lookupAnnotation()` variants, which throw `DpException` on query failure — otherwise a database
outage would be reported to the caller as "your id does not exist", inverting the retry decision.

**A lookup helper must throw a *checked* exception, not an unchecked one.** `findConfigurationByName()`
and `findPvMetadataByNameOrAlias()` originally wrapped query failures in a bare `RuntimeException`,
which escaped both of their in-client callers: it is not a `MongoException`, so it slipped past
`saveConfigurationActivation`'s `catch (MongoException)`, and `deletePvMetadata` called its helper
with no catch at all. In both cases `QueueHandlerBase`'s worker caught the escapee, logged it, and
moved on — so the job never reached `dispatcher.handleResult()` and the caller's response stream
stayed open until it timed out, with no error ever sent. That is strictly worse than a
misclassified failure: the caller gets nothing to act on.

Both helpers now throw `DpException`, like the two `lookup*` helpers above, so the compiler forces
every caller to decide what a query failure means. The regression guard is
`MongoSyncAnnotationClientLookupFailureTest`, which pins each failing lookup to an error result and
each genuine absence to the not-found/reject path. Prefer a checked exception for any
Mongo-client helper whose failure must reach the client, and catch it at the call site into the
matching `error(...)` result — never let it fall through to a rejection branch, which would invert the
retry decision.

The guard against regression is on the test side: the `sendAndVerify*` wrappers for the eight
affected Save/Delete methods assert `RESULT_STATUS_REJECT` in their `expectReject` branch, and the
observers in `AnnotationTestBase` capture `getExceptionalResultStatus()` to make that possible. Before
this, `expectReject` asserted only `isError()` and a message substring, so the naming and the wire
status could — and did — diverge silently.

**Never `upsert(true)` on an `_id` filter.** An upsert filtered by natural key (pvName,
configurationName, clientActivationId) re-creates the same logical record and is fine — that is what
`savePvMetadata`, `saveConfiguration`, and `saveConfigurationActivation` do. An upsert filtered by
`_id` cannot: if the document was deleted between the lookup and the write, Mongo inserts a
*different* document under a newly generated id, having silently written data the caller never sees.
`saveDataSet`/`saveAnnotation` therefore replace without upsert and test `getMatchedCount() == 0`,
reporting that race as a rejection.

Test `matchedCount`, not `modifiedCount`, when checking whether a `replaceOne` found its target.
`modifiedCount` is also 0 when the replacement leaves the stored document unchanged, which is a
successful save. (These documents carry an always-refreshed `updatedAt`, so that case does not arise
today — but the check should not depend on that.)

### DataSet / Annotation / Calculations CRUD invariants (issue #248 Phase 2)

Phase 2 implemented `getDataSet`, `getAnnotation`, `getCalculations`, `deleteDataSet`,
`deleteAnnotation`, and the `patchDataSet`/`patchAnnotation` deferred stubs, plus audit/entity
fields (`modifiedBy`, `createdTime`/`updatedTime` emission, `DataSet` tags/attributes). The
invariants that outlive the ticket:

- **A malformed ObjectId in a get/delete request is a REJECT, validated in the job** before any
  client call, via the shared `AnnotationValidationUtility.validateRequiredObjectId()` (blank check
  + `ObjectId.isValid()`) — new id-keyed jobs (Phase 4 patch included) must call it rather than
  hand-rolling the block. Unvalidated, the `ObjectId` constructor throws `IllegalArgumentException`
  inside the worker thread, where it escapes the job: a hang before #320, an unclassified
  `INTERNAL` since, and in neither case the reject the client is owed.
  `validateSaveAnnotationRequest` applies the same check to `dataSetIds`/`annotationIds` entries.
  (The save methods' *internal* lookups still classify a malformed id as error — documented
  divergence, predating Phase 2.)
- **`deleteDataSet` is rejected while any annotation references the dataset**; the rejection names
  one referencing annotation id plus the total count (one id is enough to act on, the count says
  whether to expect more, the message stays bounded).
- **`deleteAnnotation` cascades to the annotation's calculations document** (lifecycle belongs to
  the owner) and is NOT blocked by incoming `annotationIds`/provenance references — soft links may
  dangle. The annotation is deleted **before** its calculations: a failure between the two leaves a
  harmless orphan rather than a live annotation whose dangling `calculationsId` would break
  `getAnnotation`. Do not reverse that order.
- **`getAnnotation` is the only method that populates `Annotation.calculations`**, and a
  `calculationsId` that resolves to no document is an ERROR, never silently-empty content — the
  annotation asserts calculations exist, so absence is corruption.
- **`SaveAnnotationResult.calculationsId` is returned whenever the request carried calculations**
  — it is the addressing key for `getCalculations`, `CalculationsSpec`, and provenance links.
- **`saveAnnotation()` (client) deletes a replaced or cleared annotation's previous calculations
  document** (D8/D14) after a successful replace — the cleanup lives in the client beside the
  lookup that captures the previous document, matching where `deleteAnnotation`'s cascade lives.
  Cleanup failure logs the orphaned id but does not fail the response — the save succeeded, and a
  retry cannot remove the orphan.
- **A rejected save compensates for the calculations document it just inserted** (`SaveAnnotationJob`):
  both reject paths in `saveAnnotation()` fire before any annotation write, so the job deletes the
  freshly inserted document rather than orphaning it. On an *error* the write state is ambiguous —
  deleting could dangle a live annotation's `calculationsId` (the D16 corruption) — so the job logs
  the possibly-orphaned id instead. Do not "clean up" on the error branch.
- **`validateSaveAnnotationRequest` throws `DpException` on a lookup failure**, which the job
  dispatches as `RESULT_STATUS_ERROR`; the `ResultStatus` return carries only genuine validation
  rejections. Folding a lookup failure into `ResultStatus` routes it through
  `handleValidationError()` → REJECT, inverting the retry decision (#235) at the wire-status level
  even when the message says "error".
- **Annotation reference ids are stored canonical** — `dataSetIds`/`annotationIds` are lowercased
  to `ObjectId.toHexString()` form on save, and `deleteDataSet`'s reference check plus the
  queryAnnotations dataSets/annotations criteria canonicalize their inputs to match. These checks
  match *strings* while validation parses *binary* ObjectIds (hex-case-insensitive), so a
  case-variant id would otherwise pass validation yet bypass every reference check — deleting a
  dataset a stored annotation still references. Schema migration v3
  (`V3CanonicalizeAnnotationReferenceIds`) canonicalizes previously stored references.
- **`deleteDataSet`'s reference check-then-delete is not atomic** with a concurrent
  `saveAnnotation` (multiple workers, no transactions): a validated save can commit a reference
  after the count. Accepted v1 limitation, documented at the check like `overlapExists()`.
- **`updatedTime` stays unset on create** for all entity types; it is set on the first
  full-replace update, with `createdAt` preserved. An absent `updatedTime` means "never updated".
- Lookup helpers: `lookupDataSet`/`lookupAnnotation`/`lookupCalculations` are the interface-level
  throwing variants (`DpException` on query failure, null only for genuine absence); the `find*`
  variants collapse both to null and remain only for callers that cannot act on the distinction.
  `MongoSyncAnnotationClientLookupFailureTest` pins the classification for the new paths too.
- Test-side: asserting a document was **deleted** must use the `findXxxNoRetry` variants on
  `MongoTestClient` — the retry finders wait ~30s before reporting absence.

### Pagination Pattern

Two token families exist, split by API generation (#248 Phase 3, plan D6/D18):

- **Skip tokens** — `queryPvMetadata`, `queryConfigurations`, `queryConfigurationActivations`:
  Base64 of a decimal skip offset, decoded by `decodePageTokenSkip()` and applied by
  `applySkipPaging()` on `MongoSyncAnnotationClient` (limit+1 probe, trim, re-encode). An
  unparseable token silently resets to page 0. Converting these to opaque reject-on-malformed is
  a follow-on.
- **Keyset tokens** — `queryDataSets`, `queryAnnotations`: `AnnotationQueryPageToken`, Base64 JSON
  of `{query, lastId}`; resume filters `_id > lastId` and `applyKeysetPaging()` emits the next
  token from the last returned document's id. The **jobs** decode and REJECT malformed tokens
  before the client call (sample-status pattern); the client method takes the decoded
  `ObjectId resumeAfterId`. The `query` discriminator makes a cross-query token a rejection —
  without it, a queryDataSets token pasted into queryAnnotations decodes cleanly and silently
  skips results. `querySampleStatuses` uses the same keyset scheme with its own token type
  (`SampleStatusPageToken`).

### Query Criteria → MongoDB Filter Pattern

Build a compound `Filters.and()` from criteria list:

| Criterion type | MongoDB filter |
|---|---|
| Exact match | `Filters.eq(field, value)` |
| Prefix match | `Filters.regex(field, "^prefix")` |
| Contains match | `Filters.regex(field, ".*substring.*")` |
| Tags `$in` | `Filters.in(BSON_KEY_TAGS, values)` |
| Attribute key-only | `Filters.exists("attributes." + key)` |
| Attribute key+values | `Filters.in("attributes." + key, values)` |
| Timestamp overlap | `lte(startTime, ts)` AND (`gt(endTime, ts)` OR `exists(endTime, false)`) |

Multiple match types within one criterion are combined with `Filters.or()`.

Criteria list entries combine with **AND**; values within one criterion OR (#248 Phase 3, plan
D4 — the legacy two-bucket AND/OR scheme is gone). At most one `TextCriterion` is accepted per
request, rejected in `AnnotationServiceImpl` validation: two `$text` clauses cannot be ANDed
(Mongo fails the query with "Too many text expressions", so the client mistake would otherwise
surface as `RESULT_STATUS_ERROR` — the #235 inversion). `queryConfigurationActivations` sorts
(`startTime`, `configurationName`, `_id`) — startTime alone is not unique, and under skip paging
a non-total order drops or duplicates rows at page boundaries.

### Empty Criteria Is Match-All, and Every Query Is Bounded (issue #245)

An empty criteria list on `queryPvMetadata`, `queryConfigurations`, `queryConfigurationActivations`,
and — since #248 Phase 1 — `queryDataSets` and `queryAnnotations` means **match-all**, not an error.
The `Query*Job` classes (and the two annotation-query validation switches in `AnnotationServiceImpl`)
deliberately have no list-level emptiness check; each carries a comment saying so, because the
absence of a validation block reads like an omission. Per-criterion validation is untouched: a
criterion that *is* supplied must still be well-formed, so "no filters requested" and "a filter was
requested but is malformed" stay distinguishable.

`MongoSyncAnnotationClient.DEFAULT_QUERY_LIMIT` (100) is applied by all five when `limit` is unset,
and **the default is unconditional** — it does not depend on whether criteria were supplied. Making
it conditional would couple page size to an unrelated request field: a client removing its last
filter would silently switch from "everything" to "first 100 with a token". There is deliberately no
unbounded path left in `executeQueryPvMetadata`; before #245 an unset limit there returned every
match with an **always-blank `nextPageToken`**, so the caller could not detect the unbounded read.
Reintroducing a `limit > 0 ? ... : 0` branch restores exactly that hazard.

Keep the constant shared across all call sites — it replaced hardcoded literals so a future change to
the default cannot land on a subset — and keep the probe/token mechanics in the shared
`applySkipPaging()`/`applyKeysetPaging()` helpers on `MongoSyncAnnotationClient` (see Pagination
Pattern above for which queries use which). Both helpers guard `limit + 1` against int overflow
(proto `uint32` limit of `Integer.MAX_VALUE`); a hand-rolled paging block reintroduces both the
drift and the overflow.

**queryDataSets/queryAnnotations reject blank criterion entries** (`RESULT_STATUS_REJECT`) rather
than dropping them — a dropped blank entry turns the criterion into a silent match-all (#243 class),
and a malformed `IdCriterion` ObjectId would otherwise throw `IllegalArgumentException` inside the
worker thread and escape the job (a hang before #320, an unclassified `INTERNAL` since, never the reject).
Validation in `AnnotationServiceImpl` checks `ObjectId.isValid()` on ids and rejects blank entries in
every criterion value list; `MongoSyncAnnotationClient` then builds filters without re-filtering,
via the shared `MongoQueryFilterBuilder` helpers. (The pvMetadata/configuration queries instead rely
on the #243 client-side guard plus blank-exact-matches-nothing semantics — a known asymmetry.)

**This interacts with the #243 blank-criterion guard, and the interaction is subtle.** Before #245, a
blank-only criterion was observably a *rejection*: `nonBlank()` dropped the blank entry, the
criterion was omitted, and the server rejected the resulting empty criteria list. That rejection is
gone, so a blank-only query now legitimately succeeds as match-all. The #243 invariant still holds,
but it is narrower than "the caller does not receive the whole collection" — under #245 a blank-only
query and an explicit empty-criteria query both return everything. What #243 guarantees is that no
`"^" + Pattern.quote("")` regex is ever built, i.e. the server is never *asked* to filter on a blank
value. Assert that on the built request (`getCriteriaCount() == 0`), never by expecting an error:
`PvMetadataClientIT.testQueryPvMetadataBlankCriteriaEmitsNoCriterion` was rewritten for exactly this
reason when it failed during #245's implementation.

### Blank Criterion Values Must Never Reach the Server (issue #243)

A blank string in a `prefix` or `contains` criterion is a **silent match-all**, not a no-op. The
filter builder produces `"^" + Pattern.quote("")` and `".*" + Pattern.quote("") + ".*"`, and both
match every value — so a client that forwards an unfilled optional UI field retrieves the entire
collection while appearing to have applied a filter. The empty string survives protobuf
serialization as a zero-length repeated entry, so it also satisfies the server's "at least one of
exact/prefix/contains" check and slips past the empty-criteria rejection by making the criteria list
non-empty.

Like the #232 and #207 invariants, the failure mode is a **wrong answer rather than an error**, which
is why the guard belongs at the point where a criterion is built rather than in a validator.

`AnnotationClient.nonBlank()` is the single source for this: it drops blank *and* null entries (the
latter because protobuf's `addAll` throws `NullPointerException` on a null element), and every
criterion list is both guarded and populated through it. A criterion whose entries are all blank is
therefore omitted entirely rather than emitted empty. `TextMatch.isEmpty()` is defined in the same
terms — were it to use a plain `isEmpty()` on the lists, a blank-only `TextMatch` would pass the
guard and emit a criterion with all three lists empty, which the server rejects.

Checking a criterion list with a plain null/empty test reintroduces the bug. There is deliberately no
weaker helper in `AnnotationClient` to reach for.

Attribute keys have a milder version of the same problem: the three `Query*Job` classes validate
`AttributesCriterion.key` with `isBlank()`, so a whitespace key is an avoidable `REJECT` rather than
an omitted filter. `isBlankKey()` guards those three sites.

As of #244 the guard lives in `com.ospreydcs.dp.client.criteria.ClientCriteria`, alongside the
`TextMatch` and `AttributeCriterion` value types, because the invariant is not specific to the
annotation service: the Query API V2 `PvSelector.MetadataQuery` selector resolves through the same
`MongoQueryFilterBuilder.nameMatchFilter()` and needs the identical guard. Every criterion builder
in every client goes through that one copy. Copying the four lines into a second client is the
drift the shared helper exists to prevent.

### Query API V2 Client Wrappers (issue #244)

`QueryClient` wraps all four V2 methods (`queryBuckets`, `queryBucketsStream`, `querySamples`,
`querySamplesStream`). Three invariants outlive the ticket:

- **A mutually exclusive proto oneof never resolves a multi-arm value by preference order.** Both
  V2 oneofs enforce that, at different points. `PvSelectorParams` is a sealed interface permitting
  one record per `PvSelector` arm, so populating two does not compile. `ConfigurationCriterion`
  stays a five-nullable-arm record — it is a *repeated* field whose criteria are ANDed, so a sealed
  hierarchy would cost five records plus a wrapper and force every caller to build a heterogeneous
  list — and `buildConfigurationCriterion` therefore evaluates every arm and returns null unless
  exactly one is populated, rather than short-circuiting on the first. The anti-pattern both avoid
  is live in the same class: `buildQueryTableRequest` silently prefers `pvNameList` over
  `pvNamePattern` when both are set, handing the caller a query they did not ask for with no
  diagnostic. For the same reason `QueryBucketsParams` simply omits `sampleStatusSelector` — the
  server rejects that combination, and a field that can only ever produce a rejection should not be
  offered.
- **`configurationSelector` distinguishes "not requested" from "requested but unusable", and the
  two resolve oppositely.** Null or empty `configurationCriteria` means no restriction was asked
  for, so `buildQuerySpec` omits the selector. A *non-empty* list from which no criterion survives
  (every arm blank, or a multi-arm criterion) instead emits the **empty** selector, which the server
  rejects. **This is the #243 rule inverted and the distinction is load-bearing:** everywhere else
  dropping a blank value narrows toward correctness, because a blank prefix would have matched
  everything. Here omitting the selector *widens* the query from "only while configuration X was
  active" to the whole time range, so silently dropping a criterion the caller filled in returns
  strictly more data than they asked for with no diagnostic. Rejection is the loud outcome, and it
  matches `PvNameListSelector`, whose all-blank name list is likewise forwarded empty for the server
  to reject. Collapsing the two cases back into one unconditional drop reintroduces the silent
  widening. Note also the deliberate asymmetry with its sibling `pvSelector.metadataQuery`, whose
  empty form is **match-all** (documented in `query.proto` as of dp-grpc#149): two selectors on the
  same `QuerySpec`, opposite empty-criteria semantics.
- **The streaming builders drop `pageToken`, they do not forward it.** The params types are shared
  with the unary methods, where a token is legitimate, and the server rejects a non-empty token on a
  streaming call. `buildQuerySamplesStreamRequest`/`buildQueryBucketsStreamRequest` therefore
  suppress it; a params instance reused from a unary call would otherwise fail every time.

`QuerySamplesStreamResponseObserver` accumulates streamed pages by merging columns **by name, never
by position**, and hard-fails a page whose column set differs from the first page's. The server
seeds a column per resolved PV on every page so the sets match in practice — but an index-based
merge would silently mis-align a whole PV's values against the timestamp axis if that stopped
holding, which is a wrong answer rather than an error.
`QuerySamplesStreamAccumulationTest` drives the observer directly to cover the page shapes a real
server will not produce.

**Serialized columns are the one thing that stream cannot accumulate, and the result says so.**
Under `useSerializedColumns` the server puts every column in `serializedDataColumns` and leaves
`dataColumns` empty (`AbstractQuerySamplesDispatcher.buildColumnTable()`), so the by-name merge is
inert and merging would require deserializing each payload. The accumulated table then holds
(pages × columns) entries — each a per-page *fragment*, the same column name repeated once per page
— against a fully concatenated timestamp axis: structurally valid, but its columns do not line up
with it. Because that looks assembled, the condition is **reported** rather than left to javadoc:
`QuerySamplesStreamResponseObserver.isSerializedColumnsFragmented()` and the
`QuerySamplesApiResult.serializedColumnsFragmented` field are true whenever more than one page
carried serialized columns, and false for the unary method, the non-serialized representation, and
a single-page stream. A new streaming accumulator for a representation that cannot be merged owes
the caller the same flag.

Two behaviors the wrapper javadoc carries because the proto does not: `excludeColumnMetadata` is
**inert on the samples path** (no sample dispatcher reads it; `AbstractQueryBucketsDispatcher.java:30`
is the only call site repo-wide), so `QuerySamplesParams` does not expose it; and the non-scalar PV
rejection is **data-driven, not pre-flight** (#194) — a non-scalar PV with no buckets in the
requested window passes silently, and the same PV set can succeed on one page and reject on the
next.

### Overlap Constraint Pattern (ConfigurationActivation)

`saveConfigurationActivation` enforces that no two activations for the same `configurationName` or `internalCategory` have overlapping time intervals. The `overlapExists()` method in `MongoSyncAnnotationClient` runs two `countDocuments()` queries (one per dimension). The overlap condition for an existing record [S, E] against a new interval [newS, newE] is:
- `existing.startTime < newEndTime` (or newEndTime absent) AND
- `existing.endTime > newStartTime` OR `existing.endTime` absent

The record being updated is excluded from the check via `Filters.ne(clientActivationId, excludeId)`.

`internalCategory` is denormalized from the referenced `Configuration.category` at save time. Category changes on a `Configuration` are blocked if any activations exist for it.

### Adding a New MongoDB Collection

1. Add `COLLECTION_NAME_XXX` to `MongoClientBase`
2. Add `BSON_KEY_XXX_*` constants to `BsonConstants`
3. In `MongoSyncAnnotationClient.init()`, get collection and call `createIndex()` for key fields
4. Store collection reference as instance field on `MongoSyncAnnotationClient`
5. Register `XxxDocument.class` in `MongoClientBase.getPojoCodecRegistry()`

## Code Style Guidelines
- Java 21 is used for this project
- MongoDB is used for persistence with embedded protobuf serialization
- Package structure: `com.ospreydcs.dp.service.<component>`
- Follow existing naming conventions (CamelCase for classes, lowerCamelCase for methods)
- API method implementations follow: Handler → Job → Database Client → Dispatcher pattern
- Jobs named as `<APIMethod>Job`, Dispatchers as `<APIMethod>Dispatcher`
- Error handling uses DpException and structured logging
- **Exception logging convention (new as of #191):** when logging a caught exception, pass the exception object as the final `logger` argument so the stack trace is captured — e.g. `logger.error("methodName database error: {}", ex.getMessage(), ex)`. Older code logs `ex.getMessage()` only (no trace); migrate those to include `ex` as you touch them.
- **Never log a configuration value, system property, or connection string unredacted (#316).**
  `MongoClient.uri` carries the database password, and both `ConfigurationManager` and
  `MongoClientBase` logged it at `info` on every startup. Pass anything of that kind through
  `SecretRedactor` (`common/config`): it strips URI userinfo from any value and blanks values under
  secret-named keys. `SecretRedactorTest` captures the configuration manager's real log output at
  debug level, so a new log line there that skips the redactor fails it.
- **Test a configuration key with a value its neighbours do not have (#322).** The query response
  byte budget read `GrpcServer.incomingMessageSizeLimitBytes` from #104 until #322 and no test saw
  it, because both keys default to 4,096,000. `QueryHandler.outgoingMessageSizeLimitBytes` is now
  the only source, with no fallback to the incoming key (`MongoQueryHandlerOutgoingLimitConfigTest`).
  It is a paging boundary on the paged and streaming methods and a hard ceiling on a whole
  `queryTable` result.
- Integration tests located in `integration.<service>` packages
- Follow existing patterns for protobuf ↔ MongoDB document conversion
- Result objects use `ResultStatus` class with `isError` (Boolean) and `msg` (String) fields

## API Method Naming Conventions
- `saveXxx` — upsert (create or update) by natural key
- `queryXxx` — search with filter criteria; returns a list, paginated
- `getXxx` — single-record lookup by natural key or alias; returns `RESULT_STATUS_REJECT` if not found
- `deleteXxx` — remove by natural key or alias; returns `RESULT_STATUS_REJECT` if not found
- `patchXxx` / `bulkSaveXxx` — reserved for partial update and bulk operations; implement as stubs ("not yet implemented") until ready
- Legacy "create" references should be updated to "save" when encountered

## Ingestion Validation Framework
`IngestionValidationUtility` performs layered validation:
1. Basic request (provider ID, request ID, frame presence)
2. Timestamps (SamplingClock and TimestampList, ordering checks)
3. Legacy columns (DataColumn, SerializedDataColumn)
4. New columns (all column-oriented types)
5. Cross-cutting (unique PV names across all column types in a frame)

**Constraints:** string values ≤ 256 chars; array dimensions 1–3 (all > 0); ≤ 10M array elements; image ≤ 50MB; struct ≤ 1MB (the four value caps live in the shared `ColumnValueLimits` and bind the saveAnnotation calculations path too); timestamps non-decreasing, nanos 0–999,999,999; sample count must match timestamp count; bucket time span ≤ `Buckets.maxBucketSpanSeconds` (default 86400, validated once by `BucketSpanLimits`) — ingestion-only since #232; the query-side `firstTime` lower bound is derived per PV from `pvStats`, not from this value (see below).

### Per-PV Bucket Span Bound (issue #232)
The query-side bucket overlap filter adds a `firstTime` lower bound,
`firstTime.seconds >= beginSeconds - maxBucketSpanSeconds`, built in the shared
`MongoQueryFilterBuilder.bucketOverlapsRangeFilter()`. The span is **not configuration**: it is the
largest `lastTime.seconds - firstTime.seconds` ever ingested for each PV, recorded by the ingestion
service in the `pvStats` collection (`PvStatsDocument`, `_id` = pvName) and resolved on every query
by `MongoSyncQueryClient.resolveSpanClasses()`, which partitions the request's PVs into
power-of-two span classes, each bounded by its own actual maximum (#274, below; the V1 `queryTable`
pattern arm has no PV list and keeps `resolveMaxBucketSpanSeconds()` over the `pvStats._id`
regex matches). This replaced the #197 startup scan
that verified the whole archive against the configured limit and disabled the bound process-wide
on violation. Every failure mode is a **silent wrong answer** — a bucket the bound excludes is
missing from the result, not an error — so the invariants below are load-bearing:

- **Stats are written before the buckets, and a failed stats write fails the request.**
  `MongoSyncIngestionClient.insertBatch()` calls `PvStatsMaxSpanUpdater.recordSpan()` ahead of
  `insertMany`; a `DpException` there returns an error `IngestionTaskResult` with no buckets
  inserted. At every instant the stored maximum therefore covers every stored bucket. Do not
  reorder the two writes, and do not make the stats write fire-and-forget.
- **The stored value only grows.** The updater issues `$max` upserts in one unordered `bulkWrite`,
  gated by a per-process high-watermark cache that advances only after the bulk succeeds, so a PV
  costs one write per process lifetime unless a longer span arrives. Skipping is safe across
  processes because `$max` is monotone. Any **out-of-band writer** of `buckets` (a direct import
  that bypasses ingestion) must `$max` the affected PV's `pvStats` document — that one `updateOne`
  is the whole recourse (`doc/runbooks/schema-migration.md`, note on version 5): no rescan, no restart, and
  deliberately no kill switch for the bound. Lowering a stored value by hand needs an ingestion
  restart, or the cache skips the re-raise. In-repo out-of-band writers must do this in code:
  `QueryBenchmarkBase.BenchmarkDbClient` and the test helpers
  (`MongoTestClient.upsertPvStatsMaxSpan()`, `MongoQueryHandlerTestBase.recordPvStatsForBuckets()`)
  all record the span through `PvStatsMaxSpanUpdater` before inserting. A new direct `insertMany`
  into `buckets` anywhere must do the same — a fixture whose spans are all 0 can hide the omission
  until someone widens a bucket.
- **Never cache on the read side.** A cached span can only be too small once a longer bucket is
  ingested, and a too-small bound silently drops that bucket. The read is one `$in` on `_id`
  against a collection with one document per PV.
- **A missing `pvStats` document means the PV has no buckets** and contributes nothing to the
  bound; a request naming only such PVs gets a bound of `beginSeconds`. Do not treat absence as
  "unbounded" (one mistyped PV name would turn the query into the multi-minute full scan), and do
  not floor the bound at `Buckets.maxBucketSpanSeconds`. The corollary is a deployment constraint:
  a bucket written by a pre-#232 ingestion process after migration v5 has seeded `pvStats` is
  uncovered, so upgrade ingestion first or stop every service for the upgrade. Test code that
  inserts buckets directly has the same gap; see Testing Strategy.
- **A failed `pvStats` read is a query error, but a corrupt stored value is not.** The resolver
  throws `DpException` on a read failure, the client returns a null cursor, and every dispatcher
  reports that as an error. A stored *negative* span is instead logged at `warn` and clamped to 0 —
  no writing path can produce one (ingestion `$max`es a non-negative span; the v5 seed filters
  `$gte 0`), so it means hand-editing, and rejecting it would fail every query naming that PV and
  every multi-PV query including it. Clamping narrows that one PV to the no-document bound (D6),
  which is what D10 already chose at write time.
- **The overlap residual runs after the fetch, so the span bound is a document-fetch bound, and
  the request is partitioned by span class (#274).** Measured with `explain` on the exact
  production filter, sort, and hint: the `lastTime >= begin` half and the nanos half of
  `firstTime < end` are evaluated on the `FETCH` stage, and `totalDocsExamined` equals
  `totalKeysExamined`. Every index key inside `[begin − span, end]` is a fetched document. A single
  bound taken as the maximum over a request's PVs therefore made one long-span PV (the customer
  archive has 42-day spans) fetch that span's worth of history for *every* PV in the request.
  `SpanClass` assigns each PV to a class by its own span (class 0 for spans ≤ 1 s, which includes
  PVs with no `pvStats` document; class *k* for `2^(k−1) < span ≤ 2^k`), each class's find carries
  the class's actual maximum, and `MergedBucketCursor` merges the class cursors in
  `(pvName, firstTime)` order. A request whose PVs share one class returns that class's cursor
  directly with a filter identical to the pre-partition query, so the plan-shape test's existing
  assertions keep pinning the common case. All class cursors are opened eagerly inside the
  retrieval method's `try`/`catch`, so a class that fails to open (missing hinted index, outage)
  still reports the null cursor; `MongoSyncQueryClientMissingIndexTest` pins a two-class request.
  The merged cursor is wrapped in `TimedMongoCursor` with plain inner cursors, so the `db` stage
  covers the merge. If a future server version evaluates the residual on the index scan, the
  `totalDocsExamined == totalKeysExamined` assertion in the plan-shape test (#275) is the signal
  that the partition's cost model has changed.
  Never degrade to the unbounded scan — on the customer archive that is a four-minute query hiding a database problem
  behind slow but "successful" responses.
- **`Buckets.maxBucketSpanSeconds` is ingestion-only.** `BucketSpanLimits` validates it once
  (rejects non-positive, and anything above `MAX_CONFIGURABLE_SPAN_SECONDS` where the nanos
  conversion would overflow) and `IngestionValidationUtility` rejects frames over it. The query side
  does not read it, so changing it changes only what ingestion accepts from then on.
- **The bounds must reach the planner as index bounds, not merely filters.** The seconds/nanos
  `$or` halves of the overlap predicate cannot become index bounds and run as a residual filter on
  the fetched documents, so the scan size is set entirely by the two plain range predicates on
  `firstTime.seconds` from `MongoQueryFilterBuilder.bucketFirstTimeSecondsIndexBounds()`: the span
  lower bound and, since #271, the upper bound `<= endSeconds` implied by `firstTime < end`.
  Without the upper bound the planner's single-scan plan ran from the lower bound to the end of each
  PV's history and filtered the rest out. A predicate moved inside an `$or`, a changed index
  declaration, or a sort the index cannot serve still returns the right buckets — only after
  scanning each PV's whole history — which is why `MongoBucketQueryPlanTest` checks the `explain`
  plan shape.
- **A bound inside an `$or` branch is not a bound.** The V2 fragment `$or` puts each fragment's
  bounds inside its own branch, and the planner's single-scan plan — which it chose on the plan
  test's fixture, hint or no hint — then had `firstTime.seconds: [MinKey, MaxKey]`: every named PV's
  whole history. `MongoSyncQueryClient.fragmentsOverlapFilter()` therefore hoists the pair of bounds
  above the `$or`, over the fragments' earliest begin and latest end (#271). Any new predicate that
  wraps the overlap filter in an `$or` owes the planner the same hoisted copy.
- **Every bucket query hints the compound index, and the hint is the index declaration.**
  `MongoSyncQueryClient.bucketFind()` is the single `find()` for bucket retrieval (V1 and all three
  V2 paths): filter, `(pvName, firstTime)` sort, and `hint(MongoClientBase.BUCKET_QUERY_INDEX_KEYS)`
  — the same `Bson` object `createMongoIndexesBuckets()` passes to `createIndex`, so the two cannot
  drift. The hint exists because startup never drops an index: a long-lived archive still carries
  the `pvName`-led shapes retired in beta-1.6.0 and rel-1.15.0 plus whatever operators added, each a
  planner candidate whose scan the multi-plan trial executes before choosing, and on recent-window
  queries the planner was measured picking a `lastTime`-led index with a blocking `SORT`. The trade
  is deliberate: a missing index now fails the query with a driver error instead of degrading to a
  collection scan. Do not add a second `find()` on `mongoCollectionBuckets` in the query client.
- **That driver error only reaches the caller because every retrieval method catches it.** The find
  is issued by `cursor()`, so a `MongoException` — a missing hinted index on every call, or an
  outage on any call — is thrown there, not at first iteration. Uncaught it escapes the job into
  `QueueHandlerBase`'s worker: `dispatcher.handleResult()` never runs, and until #320 the
  caller's stream stayed open until it timed out, with no error ever sent (it now ends with an
  unclassified `INTERNAL`). So every bucket retrieval method wraps `cursor()` and returns the null cursor that each dispatcher
  turns into an error response. The V1 `executeBucketDocumentQuery` lacked that catch when the hint
  landed, which made #271's "fails loudly" trade a hang on `queryData`/`queryTable`/data-block
  export; `MongoSyncQueryClientMissingIndexTest` pins all four paths. A new bucket query method
  owes the same catch — a throw here is worse than a misclassified failure: the caller gets a
  bare status in place of the method's error response, and before #320 got nothing at all.

Schema migration v5 (`V5SeedPvStatsMaxBucketSpan`) seeds `pvStats` from the existing archive in one
`$group`/`$merge` pipeline (`$max` on match, so re-runs and concurrent upgraded ingestion are safe)
and drops the legacy `bucketSpanVerification` collection. A PV whose every bucket lacks
`dataTimestamps` or has an inverted span is left without a document rather than seeded null or
negative, either of which breaks the query side. Further per-PV ingestion statistics belong on the
same document (#201) and the same write path.

### Bucket Deserialization Must Fail as `DpException`
The query dispatchers (`QueryDataDispatcher`, `QueryDataStreamDispatcher`, `QueryDataBidiStreamDispatcher`, `QueryBuckets*Dispatcher`) catch **only `DpException`** around bucket deserialization. Any other exception escapes the dispatch loop and terminates the response stream, so the client receives **zero buckets instead of an error** — indistinguishable from "no data in range."

`BucketDocument.dataBucketFromDocument()` / `dataBucketFromDocumentV2()` therefore validate required fields up front and wrap any `RuntimeException` as `DpException`. Preserve that contract when adding deserialization logic: a malformed stored document must produce a reportable error, never an unchecked throw. In tests, insert fully-populated `BucketDocument`s (see `MongoTestClient.insertBucketDocument()`) rather than hand-rolled partial BSON.

The #197 startup scan also reported buckets missing `dataColumn`/`dataTimestamps`; that diagnostic went with the scan when #232 deleted it. A malformed bucket still surfaces as a `DpException` at query time under the contract above, and locating offenders offline belongs with #258's utility.

### querySamples Fragment Clamp Invariant (issue #207)
A `querySamples` request with a `ConfigurationSelector` resolves to a set of **disjoint** retrieval fragments. Two filters must agree on that fragment set, and they run at different granularities:

- **Database (bucket granularity)** — `MongoSyncQueryClient.executeQuerySamplesTimeOrdered()` builds a per-fragment `$or` of bucket-overlap predicates.
- **Merge (sample granularity)** — `SampleRowMerger` retains a sample only when it falls inside *some* fragment.

**Both must derive their fragments from `TimeInterval.clampToWindowBegin()`** — the single source for clamping each fragment to the page window begin. Do not reimplement the clamp at either call site. When the two disagree, the database returns buckets the merge then keeps samples from incorrectly, which is exactly issue #207: a bucket spanning the gap between two fragments passes the bucket-level filter, and its in-gap samples were never trimmed.

Like the max-bucket-span invariant, the failure mode is a **silent wrong answer** — out-of-interval data in an otherwise normal-looking result, not an error. Two related traps:

- **Never collapse the fragments** into a single `[min begin, max end)` window for sample filtering; that window spans the gaps. `computeWindowBegin()` deliberately returns only a begin — there is no correct single upper bound. Do not reintroduce a window end.
- **Every resolved PV gets a column, with or without samples.** On the samples paths the column set is the resolved PV list itself (`RowChunk` is built from it), so a PV with no in-range samples is an all-unset column. On the paths that still assemble in a `TimestampDataMap` (`queryTable`, tabular export), `getColumnIndex()` is a **mutator**: it appends unseen names to the list that determines the emitted column set, so it must be called for every column regardless of whether any sample survives trimming. `addColumnsToTable()` registers columns up front for this reason; `AnnotationCalculationsIT` (16 columns expected) is the regression guard.

### querySamples Rows Are Merged from One Time-Ordered Read (issues #274, #314)

A row of a samples result is one timestamp across every resolved PV, so a row may be sent only
once every PV's sample at that timestamp has been read. The other bucket queries are sorted
`(pvName, firstTime)`, which is **PV-major**: all of one PV's buckets, then the next PV's. Reading
that order until a byte budget trips emits rows whose later PVs were never reached, all-unset and
indistinguishable from "no sample here", and a timestamp token then resumes past them, so they are
**never returned** (#274: two PVs and a 40-byte budget returned 30 values for the first PV and 0
for the second, no error).

#274 fixed that by retrieving the window in time slices, each a query over every PV, buffered in
the pivot map and accepted or discarded whole. The slice length was a guess that grew after a
slice with few rows, so a quiet stretch inflated it and the dense data after it was read at the
inflated length, up to the full byte budget, in a structure holding 24 to 34 times the wire size.
A few concurrent long-range `querySamplesStream` requests ran the query service out of heap
(#314). The samples paths now work differently, and these are the invariants:

- **One retrieval per page or stream, ordered by bucket start time.**
  `MongoSyncQueryClient.executeQuerySamplesTimeOrdered()` opens a find per span class and group of
  PVs, each sorted `(firstTime.seconds, firstTime.nanos)`, and merges them through
  `MergedBucketCursor` with `TIME_ORDER`. There is no slice, no retry and no re-read: each bucket
  is read once. Do not reintroduce a windowed retrieval on these paths.
- **The find must have exactly one plan, and that takes two things.** The server streams the time
  order by scanning the index once per PV under a `SORT_MERGE`. With the ordinary overlap filter
  it also enumerates index-union plans over the filter's `(seconds, nanos)` `$or`s, every one
  needing a blocking `SORT`, and picks by trial; measured, it picked a blocking sort for small
  results, and a trial winner can be cached and reused for a long range.
  `bucketSamplesTimeOrderedQuery()` therefore hoists the `firstTime.seconds` bounds to the top
  level and wraps the overlap predicate in a **double `$nor`**, which leaves its meaning unchanged
  and makes it non-indexable. The predicate still comes from `fragmentsOverlapFilter()`, so it
  cannot drift (#207). Do not "simplify" the double negation away, and do not add `pvName` to the
  sort: either one brings the blocking sort back.
- **At most 50 PVs per find** (`SAMPLES_TIME_ORDERED_MAX_PVS_PER_FIND`). The server merges up to
  `internalQueryMaxScansToExplode` scans (200, measured as the limit on 8.0) and sorts in memory
  above it. The builder refuses a larger group. A request of 10,000 PVs is 200 cursors, which is
  why each sets a `batchSize` (`samplesBatchSize()`, 256 documents across the request, 4 to 64 per
  cursor): the driver default is 101 documents and then 16 MiB per cursor.
- **Every find of one retrieval is issued in one explicit session** (`SessionBoundCursor`, PR #323
  review). The merge reads a cursor only when it reaches that cursor's next bucket, so a slow PV
  group beside fast ones can go unread for a long time. Measured on 8.0.6 with the timeouts
  shortened: the server does not apply `cursorTimeoutMillis` to a cursor that belongs to a
  session; it kills the cursor when the *session* has gone unused for the session timeout (30
  minutes by default), and `noCursorTimeout` does not prevent that. Each driver cursor otherwise
  gets its own implicit session. In one shared session a `getMore` on any cursor keeps all of
  them, so do not reach for `noCursorTimeout`, and do not let a find on this path fall back to an
  implicit session. A retrieval that reads nothing at all for the session timeout still fails,
  as an error response. The span-class merge on the bucket paths (#274) does the same through
  `openSpanClassCursorsInSession()` whenever a request has more than one class: that merge is
  PV-major, so a class's cursor goes unread while other classes' PVs are streamed. A single-class
  request keeps its one cursor's implicit session. `testOneRetrievalsCursorsShareOneSession` and
  `testSpanClassCursorsShareOneSession` read the session ids from `$currentOp`. A new path that
  holds more than one bucket cursor open owes the same session. **Every consumer of a bucket
  cursor must therefore close it on every exit, including the ones that read it to its end.** An
  exhausted cursor releases an implicit session by itself, but the explicit one ends only on
  close, and it holds any unread server cursor until the session expires. `queryTable`'s
  empty-result return and the export jobs' data-block loops returned without closing until the
  PR #323 review; `QueryTableDispatcherCursorCloseTest` pins the first.
- **A row is complete when the next unread bucket starts after it.** `SampleRowMerger` keeps each
  bucket read as an open bucket with a position, a min-heap over them yields the earliest pending
  sample, and one bucket is read ahead; its `firstTime` is the watermark. That rests on a bucket's
  `firstTime` being its earliest sample, on timestamps not decreasing within a bucket, and on the
  cursor order. A violation would emit rows out of order, a silent wrong answer, so the merger
  checks each and throws `DpException`. Do not remove those checks as unreachable. **The
  `firstTime` check is made when a bucket is opened, against its first stored timestamp before
  any trimming**, not left to the row-order check: on unary paging a page can end before the late
  bucket is opened, and the next page starts after the missed row, where its retrieval trims the
  early sample and row order shows nothing wrong (PR #323 review). The pages before the bucket is
  read have already gone out without the value; the page that reads it is the error.
- **Memory is the open buckets, one cursor batch per find, and one outgoing chunk.** Rows go
  straight into the `ColumnTable` builders (`AbstractQuerySamplesDispatcher.RowChunk`); there is no
  pivot map on these paths. A bucket whose remaining samples lie past the last fragment is closed.
- **The byte budget and the row limit are checked per row, against what is being built.** The
  estimate is a conservative upper bound on the serialized `ColumnTable` and is the same on both
  paths; before #314 the unary path counted value bytes only. It has two parts: the column names
  and framing, charged once to the empty chunk (`RowChunk.emptyBytes()`), and what each row adds
  (`rowBytes()`). Charging the names to every row made a wide message go out about a quarter full
  (PR #323 review). `RowChunkSizeBoundTest` pins the bound against the real serialized size; the
  estimate has little slack left, so change it only with that test. The response envelope (token,
  `responseTime`, framing, about 100 bytes) is outside the bound and inside the default limit's
  margin under gRPC's 4 MiB. A row that with the empty table exceeds the budget is the
  indivisible-oversized error. Nothing is discarded.
- **The unary token is the next row's timestamp**, read from the merge, so one row is read past a
  full page. An exactly filled last page has no token; `testExactlyFilledLastPageHasNoToken` pins
  both sides.
- **Fragments are clamped at the begin only** (`TimeInterval.clampToWindowBegin()`), the single
  source for the client's filter and the merger's retention (#207). `computeWindowBegin()` stays
  begin-only. When no fragment remains the merger has no cursor and costs no database call.
- **Duplicate timestamps: the bucket read later wins**, as a later insert into the pivot map did.
  Read order within a PV is index order.
- **The status join is loaded in windows as the merge advances.** Rows come in time order, so the
  windows only move forward; the test is made when a row is emitted, and a row with nothing left
  is not produced. A failed load is a `DpException`. **The window length is a guess and does not
  bound memory; the count limit does** (PR #323 review). The length adapts to how many matching
  timestamps the previous window held, so a long sparsely labeled stretch doubles it without
  limit and the dense stretch after it would be loaded whole, the #314 defect over again.
  `resolveSampleStatusTimestamps()` therefore takes `STATUS_WINDOW_MAX_TIMESTAMPS` (400,000) and
  returns `StatusTimestamps.OVER_LIMIT`, holding nothing, once a window exceeds it; the merger
  halves the window and asks again. A refused load has read at most the limit plus one status
  document. Keep the limit where the timestamps are materialized: a check in the merger after
  the map is built bounds nothing.
- **Cancellation is checked on every pass of the merge loop**, so before each bucket read and
  each row, on both paths: the stream's gate, and for unary
  `OutboundReadinessGate.isCancelled(observer)`. Checking only before a read missed the rows
  still in open buckets once the cursor was exhausted. A cancelled request stops reading, sends
  nothing further, does not complete, and is `dp.outcome=abandoned`.
- **The `pvStats` span classes are resolved once per retrieval, never held across requests**
  (#232, plan D7): a stored span only grows, so a stale one is too small, and a too-small
  `firstTime` bound silently omits buckets.
- **The cursor is closed in a guarded `finally`** (`closeMerger()` → `closeQuietly()`), not
  try-with-resources; see Handler Workers Must Outlive Their Jobs.

`queryTable` and tabular export still assemble in the pivot map, with the size limit as a hard
ceiling (osprey-dcs/dp-service#321). The regression guards: `SampleRowMergerTest` drives the merge
from in-memory cursors; `MongoSyncQuerySamplesV2Test` covers it through the dispatchers, including
the two-PV byte-budget tests that count set values per column (the single-PV seam test cannot see
the #274 defect) and the #314 fixture (2 buckets read before the first message where the sliced
retrieval read 200; 200 read in total where it read 2,454); `MongoBucketQueryPlanTest` pins the
plan, with counterfactuals for the unwrapped filter and for 201 PVs.

### Outbound Flow Control on Streaming Responders (issue #274)

gRPC never blocks `onNext`; every message a slow client has not consumed is buffered in the
transport. `queryDataStream`, `queryBucketsStream`, and `querySamplesStream` therefore call
`OutboundReadinessGate.awaitReady()` (`common/grpc`) before every streamed send. The gate wraps
`ServerCallStreamObserver.isReady()`/`setOnReadyHandler()`; a plain `StreamObserver` (the unit
tests) yields a no-op gate. It is built in the dispatcher **constructor** because the handler
constructs stream dispatchers synchronously inside the service method, on the gRPC thread, which is
where gRPC requires the ready handler to be registered — a dispatcher constructed later (on a worker)
would register too late. `awaitReady()` returns false on client cancellation or after
`QueryHandler.streamReadyTimeoutSeconds` (300), and the dispatcher then closes its cursor and
returns without completing: a cancelled call has no reader, and a stalled one is better left
incomplete than given another buffered message. The trade is deliberate — a slow reader now
occupies one worker instead of the heap. `queryDataBidiStream` is client-paced and ungated.
`FakeServerCallStreamObserver` (test) drives the gate without a server.

**The gate registers a cancel handler as well as a ready handler, and both signal the same
condition.** gRPC dispatches cancellation and readiness through separate callbacks — a cancel never
fires the ready handler, and `isReady()` stays false once the call is closed — so a gate that
registered only the ready handler could not observe a cancellation that arrived while a worker was
already parked in `awaitNanos`. It slept out the entire timeout (measured at the full bound) holding
a worker for a call that already had no reader, then logged it as a drain timeout, which is the
wrong diagnosis. The bounded-worker property this design trades for rests on a cancel freeing its
worker promptly, so a future `ServerCallStreamObserver` wrapper owes the same pair of handlers.
`OutboundReadinessGateTest.testCancelWhileBlockedWakesTheWaiter` pins it; the pre-existing
cancellation tests only set the flag *before* the wait, so they exercise the pre-check, not this.

**A gate refusal must not be followed by `onCompleted()`, on any path including the empty ones.**
The empty-result branches originally discarded `emitChunk()`'s return and completed regardless, so a
stream abandoned because the client was gone was still reported to gRPC as a finished RPC. Every
send site owes the same check; `testEmptyResultDoesNotCompleteWhenTheGateRefuses` pins the two empty
branches, which are the easy ones to miss because they look like they have nothing to send.
`querySamplesStream` was missed for exactly that reason: its empty send bypassed the gate
altogether until #324 (`testEmptyResolutionDoesNotCompleteWhenTheGateRefuses` and
`testEmptyReadDoesNotCompleteWhenTheGateRefuses` in `MongoSyncQuerySamplesV2Test`). On that path a
cancel seen during the read is caught by the merge's own check, so the second test cancels after
the cursor is closed, the one point where only the gate can see it.

**A mid-read cursor failure on the samples path must be wrapped as `DpException`.** The find is
issued when the cursor is opened, but the driver fetches later batches *during iteration* — which
happens inside `SampleRowMerger`, not in the retrieval method. So a `getMore`
against a failed-over server, or a connection dropped mid-cursor, surfaces as an unchecked
`MongoException` there rather than as the null cursor the open path returns. The dispatchers catch
only `DpException`, so uncaught it escapes into `QueueHandlerBase`'s worker (the caller's stream
hung with no response before #320, and gets an unclassified `INTERNAL` since) — the same class of defect as the missing `cursor()` catch, and the reason
`SampleRowMerger.nextRow()` wraps everything it does. `testMidReadCursorFailureIsReportedAsAnError`
pins it.

**An error or reject is not sent to a client that has cancelled, and it is still counted as
`error` or `reject` (#326).** Each dispatcher family has one helper that marks the outcome, checks
for cancellation and sends: `sendError()`/`sendReject()` on `AbstractQuerySamplesDispatcher`,
`sendError()` on `QueryBucketsStreamDispatcher` and on `QueryDataAbstractDispatcher`. A new
exceptional send goes through the helper, not `QueryServiceImpl.sendQuery*ResponseError()`
directly. Two things here differ from the empty-result send on purpose. The check is
`isCancelled()`, not `awaitReady()`: one small message buffered for a slow reader costs nothing,
and waiting would hold a worker up to the timeout and then leave a live client with no error at
all. And the outcome is not `abandoned`: the request failed, or was wrong, whoever was left to be
told, and relabelling it would hide failures behind disconnects. The samples and `queryData`
helpers are shared with dispatchers that have no gate, so they use the static
`OutboundReadinessGate.isCancelled(observer)`. gRPC throws `StatusRuntimeException` from `onNext`
on a cancelled call only when the call is server-streaming or bidi **and** has no cancel handler
(grpc-stub 1.65.1: `cancelled && serverStreamingOrBidi`). A unary call never throws, so there the
skip is a no-op kept for uniformity; `queryDataBidiStream` registers no handler, so on its
null-cursor path the skip avoids the throw. That dispatcher's other error send is out of scope and
still throws on a cancelled call. Each helper logs the skipped send at debug.

**An abandoned response is `dp.outcome=abandoned`, never `success`.** The refusal paths return
without sending, and `QueryTelemetry.outcome` defaults to `success`, so before `markAbandoned()`
every stream cut short by a cancellation or a 300 s stall was counted as a successful request with a
full set of stage histograms — leaving the one condition outbound flow control exists to manage
invisible in metrics, the same defect `markFailedWithException()` exists to prevent for escaping
exceptions. Like that method it does not overwrite an outcome already set. A new gate call site owes
the same mark.

**Classify the outcome after the send succeeds, not before it is attempted.** `markAbandoned()`
preserves an outcome already set, so a path that marked its outcome *first* and emitted second
silently disabled it: the buckets stream dispatcher called `markEmpty()` ahead of `emitChunk()`, and
a refused empty send therefore recorded `empty` — a cancelled client that received nothing, counted
as a successful empty query. Both empty branches now emit first and mark only on success, which is
the order `queryDataStream` already had. The distinction is invisible on the wire (a refused send
and a genuine empty result both send nothing further), so
`testEmptyResultDoesNotCompleteWhenTheGateRefuses` asserts `QueryTelemetry.getOutcome()` as well as
the observer — an observer-only assertion passes against the wrong metric, which is how this
survived the fix to the `onCompleted()` half of the same two branches.

## Sample Status API (issue #238)

The Annotation Service implements the Sample Status API (`saveSampleStatuses`, `querySampleStatuses`,
`querySampleStatusesStream`, `deleteSampleStatuses`; the two domain-registry methods are deferred
stubs). An individual status is keyed by **(pvName, timestamp, domain, layer)** at nanosecond
precision; storage is the `sampleStatusBuckets` collection.

### Storage invariant: no duplicate identity keys
No two documents may ever assert a status for the same identity key. The save path maintains this
with a **carve-and-insert upsert** (`MongoSyncAnnotationClient.saveSampleStatuses()`): exactly-colliding
timestamps are carved out of existing overlapping documents (via `SampleStatusDocumentUtility.removeTimestamps()`),
then the incoming column is inserted whole, preserving its axis representation. Documents whose spans
overlap but whose timestamps don't collide are left untouched, provenance intact. Carve rewrites happen
**before** the insert so a mid-write failure can never leave duplicate keys (partial persistence on
error is documented API behavior). Rewritten documents take the incoming save's source/modifiedBy and
a fresh server-set updatedTime; delete-path trims keep the original provenance (deletion is not a save).

### Key semantics
- **Delete is exact at the sample axis** `[beginTime, endTime)`: boundary documents are trimmed/split
  via `removeRange()` (an evenly spaced surviving run re-emits as a SamplingClock, so an interior
  delete splits a clock document into two clocks); counts are individual statuses, not documents.
- **Query returns boundary buckets whole** (span-overlap test `firstTimeNanos < end AND lastTimeNanos >= begin`),
  ordered by (pvName, domain, layer, firstTimeNanos) — a total order under the storage invariant.
- **Keyset paging** (`SampleStatusPageToken`): the token encodes the last-returned sort position, not a
  skip offset (documents are rewritten in place, so offsets drift). Unparseable tokens are **rejected**
  per the contract — unlike pvMetadata/configuration, which silently reset to page 0.
- **No maximum document span**: sparse labeling over an arbitrarily wide range is first-class, so a
  status frame has no `maxBucketSpanSeconds`-style cap and **no #232-style firstTime lower bound may
  ever be added** to sampleStatusBuckets overlap queries.
- Validation lives in `SampleStatusValidationUtility` (whole-request reject; strictly increasing
  TimestampLists — equal timestamps would collapse identity keys).
- Config keys (`AnnotationHandler` section, in **both** application.yml files):
  `sampleStatusQueryDefaultPageSize` (10000), `sampleStatusQueryMaxPageSize` (100000, silent clamp),
  `sampleStatusSaveMaxStatuses` (1000000 per-request cap).

### QuerySpec.sampleStatusSelector (Query V2)
Supported by `querySamples`/`querySamplesStream` only; `QueryV2Resolver` **rejects** it on
bucket-oriented methods (whole storage buckets cannot represent per-sample filtering). The validated
selector is carried as `ResolvedStatusFilter` on `ResolvedQuery`;
`MongoSyncQueryClient.resolveSampleStatusTimestamps()` fetches per-PV matching-timestamp sets for one
window of the merge at a time (#314), and `TabularDataUtility.SampleStatusFilter` applies the
per-sample test as each row is emitted (INCLUDE keeps iff labeled at the **exact** timestamp; EXCLUDE drops
iff labeled). Composition with `configurationSelector` is by intersection — both the fragment retention
test and the status test are applied in the same per-sample retention decision. A DB error or corrupt
status document during the join surfaces as `DpException`/error, never as "no statuses" (in EXCLUDE
mode that would silently return filtered-out samples). A filtered sample is left out of its row, so it reads as a missing
value where another PV keeps the row, and a row with nothing left is not produced; the column set
is the resolved PV list, so an all-filtered PV still emits an all-empty column.

## Performance Benchmarking Framework
Benchmarks in `com.ospreydcs.dp.service.ingest.benchmark`:
- **`BenchmarkIngestDataStream`** / **`BenchmarkIngestDataBidiStream`**: compare `DATA_COLUMN` (legacy), `DOUBLE_COLUMN`, and `SERIALIZED_DATA_COLUMN` strategies
- Use `--double-column` or `--serialized-column` flags; `--help` for usage
- Key parameters: `numThreads=7`, `numStreams=20`, `numRows=1000`, `numColumns=200` (4000 PVs total), `numSeconds=60`

### A query benchmark must fail when it measures nothing (issue #275)

An empty query result is a normal, non-exceptional response, so a benchmark client that reports
success regardless turns "the fixture does not hold what I asked for" into a plausible-looking rate
computed over zero work. Every query client therefore returns its success result through
`QueryBenchmarkBase.resultRequiringData()`, which fails the task when the value count is zero, and
`queryScenario`'s executor-timeout and exception branches set `success = false` (leaving it true
reported a hung scenario as a pass at 0.0 values/sec). A new client owes the same.

**What the loader writes and what the clients wait for are one arithmetic contract.**
`LoadParams.bucketsPerPv()` and `QueryTaskParams.expectedBucketCount()` must agree, and they were a
floor against a ceiling: any history not dividing evenly by `secondsPerBucket` loaded one bucket
fewer than every V1 client waited for, so each task hung to its latch timeout and reported 0.0 —
the failure this ticket exists to remove, one level up. The loader now writes the trailing partial
period as a short bucket (`secondsInBucket()`) rather than the expectation dropping to a floor: a
truncated fixture leaves the last seconds of every query window holding no data, which measures a
narrower window than the one requested. `QueryBenchmarkFixtureShapeTest` pins the agreement across
bucket lengths and histories; the default one-second bucket divides evenly, so nothing else sees it.

The V1 clients terminate on a **bucket count**, not on `onCompleted()` — the bidi client also paces
its cursor requests from it — so that count must be derived from the loaded fixture, via
`QueryTaskParams.expectedBucketCount()`. It previously assumed one-second buckets and treated every
named PV as a regular fixture PV, which made all three V1 clients hang for their latch timeout and
report 0.0 under `--seconds-per-bucket != 1` or `--include-long-span`, including the documented
example command. `LoadMarker` records `secondsPerBucket` and `numPvs` for this reason, and
`--skip-load` rejects a fixture smaller than the scenarios about to run rather than querying PVs
that hold no data.

Direct bucket writers here are subject to the #232 rule like any other: `BenchmarkDbClient.insertBucketDocuments()`
records the batch's span through `PvStatsMaxSpanUpdater` **before** `insertMany`, and it is the only
`insertMany` on `buckets` in the benchmark code — the long-span fixture goes through it too.

## Testing Strategy
- **Framework**: JUnit 4 (`@Test`, `@Before`, `@After`)
- **Integration Tests**: `src/test/integration/java/com/ospreydcs/dp/service/integration/` — a
  separate source root added by `build-helper-maven-plugin` (`pom.xml`), run by Failsafe, not
  Surefire. Selecting them with `-Dit.test` needs slash-style package paths
  (`com/ospreydcs/.../**`) or `**/ClassName.java`; dotted wildcards match nothing.
- **Test Base Classes**: `AnnotationTestBase`, `QueryTestBase`, `IngestionTestBase`
- **Test Database**: "dp-test" (cleaned between tests via `MongoTestClient.init()`)
- **Merge gate**: CI runs `mvn verify`, so every integration test runs on every PR, and gates the
  merge once `build-and-test` is a required check (#250 Task 7; see Continuous Integration). A
  flaky IT then blocks every PR — fix it, in the PR that surfaced it when the fix is small; ticket
  it only when the fix is large or out of scope, and never exclude it from the gate silently.
- **Temporary Files**: `@Rule public TemporaryFolder tempFolder = new TemporaryFolder();`

### Annotation Service Test Framework

Integration tests follow a layered structure:
- **`AnnotationTestBase`** — request builders, `*Params` records, and `*ResponseObserver` inner classes for each API method
- **`AnnotationIntegrationTestIntermediate`** — starts the service and wires up the wrapper
- **`GrpcIntegrationAnnotationServiceWrapper`** — `sendAndVerifyXxx()` helpers that send a request, await response, and assert success/failure

**Response observer pattern:** Each `XxxResponseObserver` holds a `CountDownLatch`, `AtomicBoolean isError`, and result list. `onNext()` spawns a thread to process the response and count down the latch; `onError()` sets the error flag and counts down. `await()` uses a 1-minute timeout.

**A streaming observer must not give each callback its own thread.** That pattern is safe only for a
unary response, where `onNext()` itself counts down. `QueryTestBase.QueryDataResponseStreamObserver`
did it for a stream: the thread for `onCompleted()` could release the latch before the thread for
`onNext()` had stored its buckets, and `QueryAnnotationsIT` failed on `main` with 0 buckets from a
query the service had answered with 2. It also let two responses be stored out of order. That
observer now hands every callback to one single-thread executor, which keeps the handling off the
gRPC thread and in delivery order; `QueryDataResponseStreamObserverTest` pins both. A new streaming
observer that handles callbacks off-thread owes the same single thread.

**`sendAndVerifyXxx()` pattern:** Starts a thread to call the async stub, awaits the observer, asserts `isError()`/`getErrorMessage()` for failure cases or extracts and returns the key identifier for success.

**`MongoTestClient` pattern:** Add `findXxx(String key)` following the retry-loop pattern (300 retries × 100ms = 30s max) to handle asynchronous worker-thread insertion.

**Integration test structure** (`PvMetadataIT` and `ConfigurationIT` are reference implementations):
- Extend `AnnotationIntegrationTestIntermediate`
- Group tests by operation: save, query (all criterion types), get, delete, stubs
- Use `sendAndVerify*` wrappers for happy path and error cases
- Use `MongoTestClient.findXxx()` to verify DB state after saves
- For pagination, use `DpAnnotationServiceGrpc.newStub(channel)` directly with an inline `StreamObserver` and `CountDownLatch`

### Ingestion Test Framework
- **`IngestionTestBase.IngestionRequestParams`**: holds a dedicated `List<XxxColumn>` field for each column type
- **`buildIngestionRequest()`**: populates `IngestDataRequest` from params fields
- **`GrpcIntegrationIngestionServiceWrapper.verifyIngestionRequestHandling()`**: verifies all column types via `toProtobufColumn()` round-trip
- **Scalar tests**: single-PV pattern (`DoubleColumnIT`, etc.)
- **Array/Binary tests**: dual-PV pattern — scalar trigger + array/binary target (`DoubleArrayColumnIT`, `StructColumnIT`, etc.)

**`IngestionRequestParams` has one all-positional constructor with ~12 same-typed arguments, called
from 62 sites across 26 files.** Adding or removing a parameter is therefore never a local change,
and because most arguments are `null` literals of similar types, a wrong-position argument compiles
silently. Two consequences when touching it (learned in #252, which removed `valuesStatus`):

- Change every call site in the same commit; there is no overload to absorb the difference, unlike
  `IngestionClient.IngestionRequestParams`, which carries a shorter delegating constructor.
- The class hand-writes `equals`, `hashCode`, and `toString` over its full field list. A field
  removed from the declarations but left in those three still compiles — it is the *field*, not a
  type — so grepping for the proto type name misses them. Grep the lowercase field name too.

Prefer adding new state as a chained setter (as `setColumnMetadata()` does) over extending the
positional list.

### Ingestion Validation Test Coverage
- `IngestionValidationUtilityTest` (22 test cases): legacy validation, new column types, duplicate PV names, timestamp integrity

### Bucket Span Bound Tests (issue #232)
- **Direct bucket inserts need a recorded span.** `BucketUtility` and
  `MongoTestClient.insertBucketDocument()` bypass ingestion, so nothing writes `pvStats`, and a
  bucket inserted that way is found only by windows beginning in or before its first second. Record
  the span first through `MongoTestClient.upsertPvStatsMaxSpan()` (the production `$max` upsert) or
  `MongoQueryHandlerTestBase.recordPvStatsForBuckets()`; `insertPvStatsDocument()` is the raw insert
  for a stored value the updater would not write. A query test that loses buckets after a fixture
  change usually has this cause.
- **`MongoBucketQueryPlanTest`** is the repo's only `explain`-based plan-shape test: it pins the
  `[begin − span, end]` index interval on the compound bucket index, resolved through the production
  resolver from `pvStats` documents seeded through the production updater, for the V1 named and
  pattern paths and the V2 fragment-`$or` and keyset-page queries, plus the time-ordered samples
  query (#314: exactly one plan, no `SORT`, one scan per PV) — the V2 and mixed-span
  cases explaining **one find per span class**, the shape production issues since #274. Since #275
  it also carries a deep-history PV (20,000 one-second buckets ending where the other PVs' history
  ends) and asserts that the same window costs the same keys and documents 1,000 s and 19,000 s
  into that history: scan cost depends on window plus span, not on history depth, which is the
  customer-archive risk a 300-bucket fixture cannot distinguish from "bounded by the history". It
  asserts `totalDocsExamined == totalKeysExamined` on the wide-span case, pinning that the overlap
  residual runs after the fetch (the cost model behind the span-class partition); a server that
  starts evaluating it on the index would fail that assertion, which is a change to understand,
  not to silence. The mixed-span counterfactual explains the pre-#274 single-bound shape so the
  widening the partition removes stays visible in numbers. It runs against an
  adversarial index set (#271: the retired `pvName_1` and `(pvName, firstTime.seconds,
  firstTime.nanos)` plus a `(pvName, lastTime, firstTime)`), asserts every candidate plan is on the
  shipped index exactly and that the winner has no `SORT` stage, and keeps a counterfactual
  (unhinted → rejected plans on other indexes) so the fixture cannot silently stop being
  adversarial. Extend it, not a result-level test, for any change to the overlap filter, the bucket
  index, the hint, or the sort. The explain walker reads the unsharded shape only.
- **`MongoSyncQueryClientMissingIndexTest`** pins the failure *classification* the plan test cannot
  see: with the hinted index dropped, each of the four retrieval methods must return a null cursor
  rather than throw (see the catch invariant above). It asserts the healthy cursor first so a query
  broken for an unrelated reason cannot pass as a correctly reported failure, and restores the index
  in `tearDown` for the rest of the shared `dp-test` run.
- **`PvStatsMaxSpanUpdaterTest`** pins the `$max` upsert and watermark semantics through a Mockito
  mock delegating to the real `dp-test` collection (call counting, write-model capture, fault
  injection). A closed-client handle is not a substitute: it throws a driver state exception, not
  the `MongoException` the updater classifies, and cannot produce the unacknowledged case.
- **`GrpcIntegrationIngestionServiceWrapper.verifyIngestionRequestHandling()`** asserts every
  ingested PV has a `pvStats` document with a span at least the request's;
  **`ExportDataBucketSpanIT`** covers the annotation export path (seeded span finds the over-long
  bucket, no entry excludes it); **`V5SeedPvStatsMaxBucketSpanTest`** covers the seed pipeline.

## Metrics and Telemetry (issue #212)

Every service exports OpenTelemetry metrics over a Prometheus endpoint (9464–9467, one per service),
on by default. `doc/metrics.md` is the operator reference — what is measured, the query stage
breakdown, the slow-query log, and the PromQL. The invariants that outlive the ticket:

### Initialization order is load-bearing, and never `GlobalOpenTelemetry`

`DpTelemetry.init()` must run **before** `initService_()`. `DpMetrics` creates each instrument lazily
against whatever meter `DpTelemetry` holds at first use, and the Mongo client and the request
handlers build their instruments during their own init — so an instrument created before `init()` is
bound to the no-op meter and silently records nothing for the life of the process. `GrpcServerBase.start()`
has the order right; a new server implementation must keep it. Since #293 `init()` is the first
thing `start()` does, ahead of the gRPC bind as well, and `initService_()` runs later on the init
thread: the rule is unchanged and holds by a wider margin.

`DpTelemetry` never touches `GlobalOpenTelemetry`. That global is settable once per JVM and warns on
every later attempt, while the integration tests build many servers in one JVM. Every lookup goes
through `DpTelemetry.meter()`, which is also what lets a test install its own SDK with an in-memory
reader (`initForTest`/`resetForTest`) and tear it down again.

**An unbindable metrics port fails startup** (the #254 rule: a service that cannot complete
initialization must not serve). `start()` therefore also shuts telemetry down when the gRPC bind
fails: a gRPC port conflict throws with the metrics port already bound, and the shutdown hook that
would release it is registered only after the bind, so without that an in-process retry would hit
a port its own previous attempt still held and report a telemetry bind error in place of the real
failure. A failed `initService_()` releases it by a different route since #293: `run()` shuts
telemetry down before it exits.

**`shutdown()` discards the cached instruments, and that is a production requirement, not tidiness.**
Every `DpMetrics` instrument is bound to the meter of the provider being closed. Left cached, the
retry path above builds a fresh SDK that no instrument points at, and the process records nothing
for the rest of its life while reporting a healthy startup. `DpMetrics.discardInstruments()` is
named for production rather than tests for this reason; `initForTest` calls it too, so a test class
is self-correcting rather than dependent on a prior `tearDown`. `DpTelemetryTest`'s
`testShutdownDiscardsCachedInstruments` pins it, and asserts on the recorded *value* after shutdown
rather than installing another SDK first — routing through `initForTest` would mask the very
behavior under test.

**Telemetry shuts down after the handler drains, not after the gRPC server terminates.**
`stopServer()` calls `finiService_()` before `DpTelemetry.shutdown()`. The server terminating is not
when in-flight work finishes: `QueueHandlerBase.fini()` runs `executorService.awaitTermination()`,
and the jobs still draining there record `dp.handler.*`, `dp.query.*` and `dp.ingest.*` as they
complete. Shutting the SDK down first sent every one of those into a closed provider. `finiService_()`
is idempotent (`handler = null`, plus `QueueHandlerBase`'s own `shutdownRequested` guard), so the
JVM shutdown hook and `blockUntilShutdown()` cannot double-drain.

**The SDK's own shutdown hook is disabled, and that is what makes the order hold on a `SIGTERM`.**
The JVM runs every hook at once, so `AutoConfiguredOpenTelemetrySdk`'s hook closed the provider and
the Prometheus endpoint at the signal, beside `stopServer()` and ahead of the drain it was ordering
telemetry after. From #212 until #331's Task 9 measured it, the ordering above held only for a
stop that was not a signal: on a `SIGTERM` during a drain the endpoint went down 0.17 s after the
signal and the drain ran on for 17 s. `DpTelemetry.init()` calls `disableShutdownHook()`;
`stopServer()`'s `shutdown()` is the only one and flushes the final export.
`DpTelemetryPrometheusTest.testTelemetryIsShutDownOnlyByTheServerStop` scrapes from a hook in a
child JVM. Log4j's hook does the same to logging and is not disabled, which is why a stop's last
log lines are missing (`doc/running.md`).

### Instrumentation must never disturb the request it measures

Recordings happen in a `finally` on the response path, after the client's response has gone out. An
exception escaping there would be thrown from a finally block, replacing whatever the try block was
doing — so a metrics failure would present as a service failure. The composite recording sites are
therefore guarded by a `catch` that logs and continues: `IngestionTelemetry.record()`,
`QueryTelemetry.logSlowQuery()`, and both `DpMongoCommandListener` callbacks (which also must not
throw into the driver).

The bare single-instrument calls in `QueueHandlerBase.executeJob` are deliberately unguarded — an
SDK `record()`/`add()` does not throw on the recording path, and wrapping each in its own try would
obscure the `finally` that keeps `workers.active` balanced. Add the guard when a site does something
that *can* fail: string formatting, a log call, or several recordings that must not be left
half-applied.

For the same reason `QueryTelemetry.complete()` is **idempotent**: every job calls it from a
`finally`, but the streaming dispatchers also complete early on error paths and the bidi dispatcher
outlives its job. A second recording would double-count the request in every histogram and counter —
an inflated request rate that still looks plausible, so no test would catch it.

**An unchecked throw out of a job must be classified before `complete()` runs.** `outcome` defaults
to `success`, so the escape documented throughout this file — the throwable reaches the worker, the
dispatcher never answers, and the caller's stream hung until it timed out (it is ended with
`INTERNAL` since #320) — was recorded as a
*successful* request with a full set of stage histograms, leaving the error rate flat for precisely
the requests that failed hardest. All three query jobs therefore `catch (RuntimeException)`, call
`telemetry.markFailedWithException()`, and rethrow. That method does not overwrite an outcome
already set, since a dispatcher that rejected and then threw has classified the request more
precisely. A dropped job gets the same treatment through `HandlerJob.discarded()`, which
`enqueueJob` calls when an interrupt discards a job that will never run.

**`QueryTelemetry`'s mutators are `synchronized`, and that is load-bearing.** On
`queryDataBidiStream` the worker thread calls `complete()` while gRPC threads still call
`recordResponse()` through `QueryResultCursor.next()`. An earlier version left the counters
unsynchronized on the reasoning that the dispatcher held its `cursorLock` — but `complete()` does
not acquire `cursorLock`, so the two monitors established no happens-before edge, and `long` fields
are not atomic under the JMM. Sharing this object's monitor across the mutators and `complete()` is
what makes the published values correct.

**`dp.query.response.bytes` measures the message actually sent.** The `send*` helpers on
`QueryServiceImpl` return the response they put on the wire so a dispatcher can size that rather
than the nested payload it passed in — the outer message adds a `responseTime` and its framing. Six
of the eight dispatchers were measuring the nested result while two measured the outer, which made
the metric incomparable across query methods. Using the return value also drops a redundant
`build()` of the repeated bucket list on the streaming hot path. The counters deliberately exclude
exceptional and pre-retrieval empty responses (see `recordResponse`'s javadoc): those requests are
identified by `dp.outcome` instead, so the ratio to `dp.query.requests` is bytes per *request*, not
per message.

### The attribute vocabulary is closed (D8)

The complete set of attributes dp instrumentation may attach is `dp.service`, `dp.job`, `dp.stage`,
`dp.outcome`, `rpc.method`, `db.operation.name`, `db.collection.name`, `db.namespace`, `error.type`
— all declared on `DpMetrics` and each bounded by something small and fixed. `dp.outcome`'s values
are `success`, `reject`, `error`, `empty`, and `abandoned` (a streaming response cut short by a
client cancellation or a readiness timeout, #274).

**A PV name, provider id, client request id, page token, or user identity must never become an
attribute.** A facility with 10^5 PVs would turn one histogram into 10^5 time series; that is how a
metrics backend is taken down by the service it monitors, while the service exports happily.
Per-request detail of that kind goes in the slow-query log line, which carries the PV names precisely
because the metrics do not. Integration tests assert the attribute key set of every dp metric and
that no PV name appears as any attribute value; keep them passing rather than widening them.

gRPC's own metrics are **not** governed by this vocabulary — they come from grpc-java's
instrumentation and are labeled `grpc_method` (fully qualified, e.g.
`dp.service.query.DpQueryService/queryData`) and `grpc_status`. Cardinality is bounded by the method
set, so the intent holds.

### Every duration is seconds, on one explicit bucket ladder (D9)

`DpMetrics.DURATION_BUCKET_BOUNDARIES_SECONDS` — 1 ms to 120 s — with unit `s`, per OTel semantic
convention. The SDK's default boundaries were chosen for milliseconds: with unit `s` every
observation a healthy service produces lands in the first bucket and every percentile above p50
reads as the bucket edge — plausible-looking, meaningless numbers. Every instrument is declared on
`DpMetrics` and duration histograms are built through its private `durationHistogram()` helper, so a
new one cannot miss the ladder; add instruments there rather than building one at a call site, and
convert with `DpMetrics.nanosToSeconds()`.

### Things that are measured where they are for a reason

- **Every handler job is timed by `QueueHandlerBase`**, not by the job. `enqueueJob` is the single
  enqueue path (`requestQueue.put` appears nowhere else — worth grepping for), and the worker records
  `queue.wait`, `job.duration`, and the `workers.active` delta around `execute()`. A new job type is
  covered with no work; a job that enqueues itself some other way is not covered at all.
- **Every cursor-returning query-client method wraps its cursor in `TimedMongoCursor`.** The driver
  issues the initial `find` on the first `hasNext()` and `getMore`s as iteration proceeds, and
  decoding happens in `next()` — so timing the `executeQuery*()` call alone attributes nearly all
  database time to `process`. Measured on a 50-bucket query, `db` was half of `total`. The wrapper
  cannot move inside `bucketFind()`, which must keep returning the `FindIterable` that
  `MongoBucketQueryPlanTest` explains.
- **There is no queue-depth gauge**, and its absence is not an oversight: the request queue has
  capacity 1, so depth reads 0 or 1 forever. Saturation is `workers.active` against `workers.max`,
  and the wait it causes is the `queue.wait` distribution.
- **Ingestion RPC duration is not ingestion latency.** Ingestion acks on enqueue and persists later
  on a worker, so `grpc.server.call.duration` measures validation and enqueue only. `dp.ingest.duration`
  measures arrival to end of handling, and is recorded in a `finally` with the outcome defaulting to
  `error`, so a request that fails hard enough to escape its own job is counted as the failure it is
  rather than vanishing from every counter.
- **The shared server-builder helper is what the ITs exercise.** `GrpcIntegrationServiceWrapperBase`
  builds an `InProcessServerBuilder` directly, so anything added only in `GrpcServerBase.start()` is
  untested. Both call `DpTelemetry.configureServerBuilder()`. (The in-process server still produces
  no `grpc.server.*` series, so an IT must assert on the dp instruments, not on those.)
- **`ServicesResourceTransformer` must stay in the shade configuration.** The OTel autoconfigure
  module discovers exporters through `ServiceLoader`, and two exporter jars each ship a
  `META-INF/services/...ConfigurableMetricExporterProvider`. Without the transformer the last one
  copied wins silently and the shaded jar finds `prometheus` or `otlp` but not both, depending on jar
  order. The commented-out per-service shade executions in `pom.xml` predate this and carry only a
  `ManifestResourceTransformer`; re-enabling one means adding the transformer to it as well.

### `db.client.operation.duration` does not mean what it appears to

All four verified against a real MongoDB, and each produces a plausible wrong answer rather than an
error:

- **`error.type` covers only commands the server refused, never a write error.** A duplicate key,
  failed validation, or any per-document write error is carried in the response body of a command the
  server *answered successfully* — the driver emits `commandSucceeded` while throwing to the caller.
  An alert assuming every database exception raises this rate would never fire.
- **A database outage makes the metric go silent rather than raising an error rate.** A
  server-selection failure emits no command events at all. Alert on absence of data.
- **`error.type` is the driver event's exception class, not the caller's.** A bad index hint arrives
  as `MongoCommandException` while the caller catches `MongoQueryException`.
- **`countDocuments()` issues an `aggregate`, not a `count`.** Only `estimatedDocumentCount()` issues
  `count`.

Correlation of a command's start (which carries the collection) to its end (which carries the
duration) is a `ThreadLocal`, not a map: the driver delivers both on the same thread, verified across
3364 commands on 25 threads. A map would need an eviction policy for an end event that never arrives.

### RPC-layer validation rejects are invisible to `dp.query.requests`

A request malformed enough to fail `QueryServiceImpl`'s field validation is rejected before the
handler is entered, so no `QueryTelemetry` exists and nothing is counted. Resolution-stage rejects
*are* counted (`completeRejectedResolution`) — the asymmetry is easy to miss.

Nor are they visible as gRPC errors: the service reports a rejection as an `OK` response carrying
an `ExceptionalResult` payload, so `grpc_status` stays `OK`. Verified against a running service —
an empty `queryData` request produced two `grpc_server_call_started_total` and one
`dp_query_requests_total` point, all `OK`. Counting them needs a telemetry context created at the
service layer; that is a follow-on. Until then the only signal is the difference between the two
counters, which `doc/metrics.md` documents as a prompt to read the log rather than a number to
alert on.

### The three timing layers nest, and the two gaps are not interchangeable

`dp_query_stage_duration_seconds{dp_stage="total"}` starts at **handler entry**, not at the wire.
Around it sit `grpc_server_call_duration_seconds` (the gRPC call, including decode) and, outside
that, whatever the client measures. The three nest strictly, and the gaps were measured under load
(#212 Task 11, 100 concurrent `queryDataStream` requests): ~9 ms/request between the gRPC span and
the handler span, ~16 ms/request between the client and the gRPC span.

So a client complaint of a slow query is not refuted by a healthy `dp_query_stage_duration` — that
histogram cannot see request decode, response wire time, or client-side deserialization. Compare
against the gRPC family for the first, and note that the two families' method labels do not join:
`grpc_method` is fully qualified (`dp.service.query.DpQueryService/queryDataStream`) where
`rpc_method` is bare.

Within the handler span, `process` is computed as `total` minus the three measured stages, so the
four stage fractions sum to 1 unconditionally. That identity is arithmetic, not a check that the
stages are attributed correctly; do not treat it as one.

### Testing telemetry

`DpTelemetry.initForTest(sdk)` + an `InMemoryMetricReader` is the seam; `GrpcIntegrationTestBase`
installs one before any wrapper's `init()` and resets after every `fini()`, so a handler closing its
observable-gauge registration still finds a live meter provider.

**Both services record their measurements after the response the client is waiting on has been
sent** — `QueryTelemetry.complete()` once `executeAndDispatch` returns, ingestion's on the worker
long after the enqueue ack. A test asserting as soon as the stub returns races the recording and
fails intermittently against correct code. Poll the relevant `*.requests` counter to a deadline; at
the unit level, enqueue a barrier job **of a distinct class** (so it gets its own `dp.job` point and
cannot inflate the counts under test) and wait for it to start.

`QueryHandler.slowQueryLogThresholdMillis` is resolved **once per JVM** and `ConfigurationManager`
folds `-D` overrides in once at singleton init, so there is no per-test override: it is set to `0` in
`src/test/resources/application.yml` for the whole suite. Production stays at 1000.

## Schema Migration (issue #254)

Schema changes are delivered by a versioned migration runner that executes during
`MongoClientBase.init()`, and the mechanism **fails closed**: a database whose schema version the
binary cannot establish stops the service rather than being served from. Operator documentation is
`doc/runbooks/schema-migration.md`.

- **Adding a migration**: implement `Migration` in `common/mongo/migration/migrations/`, add it to
  `SchemaMigrationRunner.MIGRATIONS`, and bump `SCHEMA_VERSION`. The version is a plain integer owned
  by the code, deliberately *not* derived from the Maven project version — most releases change no
  schema, so the two move at different rates.
- **Migrations operate on `MongoDatabase`/`Document`, never the POJO document classes.** The codec
  registry is bound to the *current* class shape, while a migration by definition reads documents
  written under a previous one. This also keeps an old migration working after the classes move on.
- **Every migration must be idempotent**, and must say why in its Javadoc — the runner cannot enforce
  it. A crash between applying and recording the version re-runs it, as can the stuck-claim recovery.
  Since #292 it must also be safe late and concurrently, and comment its operations; see The
  migration claim is a lease, below.
- **From v6 on, a migration's Javadoc also answers two questions about the previous build**
  (#331, D8), and its release note repeats them: what a write from the previous build does if it
  lands mid-migration (tolerated, or named as the reason every service must be stopped first),
  and whether the previous build may serve the migration's partly applied state, which an
  operator reads before removing `applyingVersion` to roll back. Silence means no. v1–v5 are not
  annotated: their previous build never reads `applyingVersion`.
- **Index changes are migration steps**, so `createMongoIndex*` stays purely additive. Reconciling
  live indexes against the declared set instead would drop an index an operator added deliberately.
  Migrations therefore run **after** collection init but **before** every `createMongoIndexes*()`
  call; that ordering is load-bearing, see below.

### Absence of a marker is resolved by emptiness, not assumption

No marker plus no documents in any managed collection is a **fresh install** (stamped at the current
version, nothing run); no marker plus any document is a **legacy database** (migrated from 0). Neither
can be assumed: always-version-0 replays an accumulating list against every fresh install, while
always-current silently stamps a real unmigrated deployment as done — the failure the mechanism
exists to prevent.

`SchemaMigrationRunner.MANAGED_COLLECTION_NAMES` must list every `COLLECTION_NAME_*` constant on
`MongoClientBase` (except `serviceMetadata`, which holds the marker itself). That includes
`COLLECTION_NAME_BUCKET_SPAN_VERIFICATION_LEGACY`, the marker collection of the startup bucket-span
check #232 removed: no client initializes it any more and migration v5 drops it, but the constant
stays so a pre-v5 database holding only that marker still reads as legacy. A collection omitted
makes a populated database look fresh and skips every migration — verified against MongoDB 8.0:
with `bucketSpanVerification` missing from the list, a database holding only that marker reported
zero migrations applied and was stamped as current.

The probe asks "has any build ever used this database?", which is broader than "does it hold service
data" — a prior deployment's marker still counts when the data collections have been emptied.
Including a collection can only push a database toward "legacy", never "fresh", and that is the safe
direction, since every migration is idempotent.

`SchemaMigrationRunnerTest.testManagedCollectionListCoversEveryDeclaredCollection` pins this by
reflection over `MongoClientBase`, which is why **every collection constant — the legacy one
included — must be declared there**: a constant declared on any other class falls outside a test
whose whole promise is that a collection cannot be forgotten (the legacy constant originally lived
on the deleted verifier, and the test had to reflect over two classes to see it).

### Every marker write checks `matchedCount`

`recordApplied` and `releaseClaim` filter on `_id: "schemaVersion"` (and, since #292, on the claim
token; so do `heartbeat` and `markFailed`), and a filtered update that matches nothing writes
nothing while reporting no error. Both therefore test
`getMatchedCount() == 0` and throw — the same convention the annotation client's `replaceOne` calls
follow, and for a sharper reason here: `recordApplied` runs *after* the migration has already changed
the data, so an unchecked write leaves migrated data with no record of it, and the run continues to
report success. Any new marker write must check the same way.

### The claim wait is one deadline, measured from the last sign of life

`SchemaMigrationRunner.migrateOrWait()` is a single loop carrying one deadline across every claim
attempt, including claims after another process releases without completing, the wait for a claim
to go stale, the orphaned-operation check and the takeover attempts (#292). It was originally a
pair of mutually recursive methods, each allocating a fresh timeout, so the bound the class
documents was not the bound in force, and repeated takeovers grew the stack. **Do not reintroduce
a per-attempt timeout**: a failed claim or takeover attempt never moves the deadline.

Since #293 the deadline is "now plus the claim wait" as of the last **sign of life**, not as of
entry, because a waiting process is now up and `NOT_SERVING` and exiting every five minutes of a
long migration was a crash loop. Exactly three observations extend it:

- the holder's `heartbeatSeq` changing under the same token, or the claim passing to a token this
  waiter has not seen (once per token, which a takeover by another waiter needs);
- the recorded schema version advancing;
- the orphaned-operation check **succeeding** and finding an operation still running. That wait is
  finite (the operation is a scan that ends), and it is the state a `SIGTERM`'d migrator leaves.

**The sign of life is judged against the last pair this waiter read, in variables of its own
(`lastToken`/`lastSeq`), never against `watchedToken`/`watchedSeq`.** The staleness watch is reset
to null in three places, so "differs from the watched pair" is also true the first time a claim is
seen and every time the same dead pair is seen again after a reset. A deadline extended on that
test is extended for ever by a holder that has shown nothing;
`testClaimWhoseHeartbeatNeverMovesDoesNotExtendTheWaitWhenItsWatchRestarts` pins it. The first
claim read after entry, or after the marker was unclaimed, extends nothing.

Three states keep the five-minute exit because no observation distinguishes "slow" from "never":
a claim with no token (a 1.16.0 holder), an orphaned-operation check that fails (through mongos,
every deployment without the `inprog` grant), and a marker that is unclaimed but never claimable.
An unconditional indefinite wait was rejected: on a sharded deployment without the grant a dead
holder would never be reported to anyone. A failed read of the marker still ends the wait; the
process exits, is restarted, and rejoins.

### The migration claim is a lease (issue #292)

A process killed while it held the claim used to leave it held forever. The holder now increments
`heartbeatSeq` on the marker (`ClaimHeartbeat`), and a waiting process that sees it stop takes the
claim over (`SchemaVersionMarker.takeOverClaim()`) and resumes from the recorded version. The
bounds on that takeover are as much the design as the takeover:

- **Every marker write by a holder filters on its `claimToken`, and on `migrating: true`.**
  `recordApplied`, `releaseClaim`, `heartbeat` and `markFailed` take the `Claim`. The second
  condition is for the 1.16.0 form of the manual clear, which sets `migrating: false` and leaves
  the token: on the token alone, a live holder cleared that way went on recording versions against
  a marker that read unclaimed. A holder displaced while stalled still believes
  the claim is its own; an unfenced write would overwrite the new holder's version or release its
  claim, with no error. A write that matches nothing re-reads the marker and reports one of three
  things: the marker is gone (the pre-lease error), another token holds it, or no token does, or this
  token with `migrating` false (an operator cleared a live holder's claim, by either form). The last two are `ClaimLostException`, which must never
  be answered with `markFailed`: the claim is someone else's. A new marker write needs the same
  filter and the same check.
- **Staleness is observed, never compared.** A waiter remembers the `(claimToken, heartbeatSeq)`
  pair and when, on its own `nanoTime`, it first read it; the same pair for
  `schemaMigrationStaleAfterSeconds` is a stale claim. `migratingHeartbeat` is for operators and no
  code reads it. A filter comparing it with `$$NOW` matches a marker with no such field (a missing
  value sorts below any date), and that marker is a live 1.16.0 migrator. A claim with no token is
  never taken over.
- **A failed migration marks its claim and is never taken over.** `applyPending()` writes
  `migrationFailed` for a `DpException` or `RuntimeException` out of `apply()`, and a waiter that
  reads the flag throws at once. An `Error`, a mark that could not be written, and a marker-write
  failure leave no flag; the cap covers them. A fresh claim unsets the flag, because the 1.16.0
  runbook clear leaves it behind and a kept flag would make every waiter exit against a healthy
  holder from then on.
- **At most `MAX_TAKEOVERS_PER_VERSION` (3) takeovers without the version advancing.** The image
  runs with `-XX:+ExitOnOutOfMemoryError`, so a migration that runs its process out of memory
  writes no flag and is indistinguishable from a kill. The cap is the only thing that stops it
  being retried forever. It is a constant on purpose.
- **A takeover waits for the previous claims' operations to end.** A killed client's operation
  runs to completion on the server (measured for `updateMany` and `$group`/`$merge`, standalone and
  through mongos). Every migration operation carries the comment `dp-schema-migration:<token>`
  from `MigrationContext`, and the waiter runs `$currentOp {allUsers: false}` for that prefix
  before each takeover attempt, at `ORPHAN_CHECK_INTERVAL_MILLIS`, not on every poll. If the check
  fails the takeover is refused: do not make it proceed. **Through mongos the check needs the
  `inprog` action even for the user's own operations** (a mongod does not), so a sharded
  deployment without that grant never takes over and still needs the manual clear; the runbook has
  the role. `run()` therefore runs the check once at every startup (`probeOrphanCheck()`) and logs
  a `warn` when it is refused, so the missing grant shows on an ordinary start and not first in
  an incident. The probe must never fail startup. An operation with no comment is invisible to
  the check.
  `MigrationOperationCommentTest` fails any command a shipped migration starts without the comment
  unless its name is in an exempt set (`dropIndexes`, `drop`). It lists what is exempt, not what is
  checked, so a new kind of command is caught by default. `createIndexes` cannot carry a comment in
  driver 5.4.0 and an index build survives its client: a migration that needs one needs its own
  design first, not an entry in the exempt set.
- **Migrations must be safe late and concurrently, not only idempotent.** Only the marker is
  fenced. A displaced holder's data operation runs beside the new holder's, and can finish after
  later migrations and after the services start. A write must be filtered on the state it was
  computed from, or be monotone. v2 and v3 shipped as a read followed by an `updateOne` on `_id`
  alone, which overwrote a concurrent `saveAnnotation` with the canonical form of the old value;
  their filters now include the arrays that were read.
- **The heartbeat is stopped in a `finally`**, and each beat is under its own `catch (Throwable)`.
  One that outlives its migration keeps a dead claim fresh forever; one that dies makes a live
  migrator look dead. It is also stopped before the release on the success path, so no beat finds
  the token gone.
- **The takeover returns the version to resume from**, and it can be the target (apply nothing,
  release) or above it (a newer build's claim: release, then refuse to start). The filter does not
  include the version and `recordApplied` does not move the heartbeat.
- The lease timings are validated at the top of `run()` on every startup, so a bad value fails the
  deployment that introduced it. Both keys are in both `application.yml` files.

"Exactly one waiter wins" assumes a majority-acknowledged marker write, which mongos deployments
do not have until #291; the consequence is two migrators at once, which the rule above tolerates.
A process that takes over is killed by the same probe as the one before it, so #292 does not by
itself end a probe-kill loop. #293 does, for a deployment whose probes are configured for it: see
Startup: Bind First, Initialize in the Background.

### The async client skips the version check, and that is a deployment constraint

`MongoAsyncClient.runSchemaMigrations()` returns true without doing anything: the reactive driver has
no synchronous `MongoDatabase`, and the async client is not a separate database — it connects to the
one the sync clients migrate. It does **not** fail startup, because refusing there would stop a
process that has no migration to perform and no way to perform one.

What it cannot do is verify that the database matches the schema its binary expects. That is only
acceptable while the client stays off every production path (today its sole construction is in
`MongoAsyncIngestionHandlerTest`). **Putting it into service requires implementing the version check
first** — read the marker via a short-lived sync client — or that process serves requests against a
schema it never verified.

### A text index is identified by its `weights`, never its key or name

MongoDB stores a text index as `key: {_fts: "text", _ftsx: 1, <ascending fields>}` with the indexed
text fields moved into a separate `weights` document. Two text indexes over different fields therefore
have **identical key documents**. Matching a text index by key finds both or neither; matching by the
default derived name misses one created explicitly under another name. Match on `weights`.

**Mongo permits only one text index per collection.** Replacing one is therefore a drop-then-create,
and the drop must precede any `createIndex` for the replacement or it fails with
`IndexOptionsConflict` — a startup failure, not a stale-index performance cost. This is why the
migration runner is ordered ahead of index creation in `init()`.

### A stored field rename must move its index declaration in the same change

Renaming a BSON field without moving the `BsonConstants` key and the index declaration that uses it
has index creation rebuild, moments after the migration drops it, an index over a field no document
has any more — while the marker records the migration as applied. Caught end-to-end during #254; the
constant and index line ship with the migration, not with the document-class rename.

### `Instant` round-trips through BSON as `java.util.Date`

BSON has one date type, and the driver's default decoding target is `Date`. So
`Document.get(key, Instant.class)` on a value written as an `Instant` throws `ClassCastException`
rather than returning null. Convert explicitly (`SchemaVersionMarker.readInstant()`) when reading
timestamps out of a raw `Document`.

### Startup failure stops the process

`GrpcServerBase.initService_()` returns `boolean`, and a false return, like anything thrown, ends
the process with a non-zero status. Before #254 it returned `void` and all four servers logged and
returned, so a service whose Mongo connection or handler init failed went on to serve requests
against an uninitialized handler. Any new server implementation must return its
`serviceImpl.init(...)` result rather than swallowing it. Since #293 the failure travels by a
different route, described next.

## Startup: Bind First, Initialize in the Background (issue #293)

`GrpcServerBase.start()` binds the gRPC port, then runs `initService_()` on the thread
`dp-init-<service>` and returns. Initialization includes the schema migrations, which take hours on
a large archive, and with nothing listening for that long a Kubernetes probe killed the pod that
was migrating. Until initialization succeeds the health service reports `NOT_SERVING` and every
other call ends `UNAVAILABLE`. Operator documentation is `doc/running.md` (probes) and
`doc/runbooks/schema-migration.md` (the upgrade procedure). The invariants:

- **Every `main()` is `server.run()`, and `run()` is the only place a failed initialization
  becomes an exit status.** It calls `start()`, then `blockUntilShutdown()`, then, in state
  `FAILED`, closes the gauges, shuts telemetry down and calls `exitProcess(1)`. `System.exit()`,
  not a throw out of `main()`: a throw ends the process only if no non-daemon thread remains.
  `start()` still throws for what fails before the init thread exists (the metrics bind, the gRPC
  bind). A new `main()` that calls `start()` and `blockUntilShutdown()` itself exits 0 after a
  failed initialization.
- **The anti-pattern changed shape.** Before, it was a process serving from an uninitialized
  handler. Now it is a process that is alive, bound and `NOT_SERVING` for ever, which a supervisor
  that does not probe readiness (every deployment outside Kubernetes) never notices.
- **The lifecycle is one field under one lock**: `INITIALIZING`, `READY`, `FAILED`, `STOPPING`,
  and since #331 `SCHEMA_CHANGED` (terminal too; see Leaving Service When the Schema Changes).
  **`FAILED` is terminal**: `System.exit()` runs the shutdown hook, and `run()` chose the exit
  status from that field, so `stopServer()` must not overwrite it.
- **The init thread's failure path depends on nothing that can fail.** The failure reaches
  `main()` only through the server terminating. The move to `FAILED` and `server.shutdownNow()`
  are in a `finally`, and the log call is under its own `catch (Throwable)` (formatting an
  arbitrary exception can throw, the PR #318 case). The thread does nothing else there: no
  telemetry shutdown, no `finiService_()`. **`shutdownNow()`, not `shutdown()`**: a graceful
  shutdown waits for open calls, and with one health `Watch` connected the server never
  terminated and `run()` never exited (measured, PR #333 review). The gate never opened, so only
  health calls can be cancelled by it.
- **The "service ready" log call is outside the `try` that catches an initialization failure.**
  Inside it, a throw from that call, made after the move to `READY`, was reported as a failed
  initialization and an exit that `failInitialization()` then did not make. `becomeReady()` ends
  with the move to `READY` and logs nothing, so a throw from it always means not ready.
- **A fatal error on the init thread halts with status 3**, through the overridable
  `haltProcess()`, as on a handler worker (`QueueHandlerBase.isFatal()`). It does not take the
  exit path: one process must not report the same condition with two statuses.
- **`finiService_()` is called by the stopping thread only from `READY`.** In `INITIALIZING` the
  handler is half built and belongs to the init thread. An init thread that finishes into
  `STOPPING` does not open the gate; if it succeeded it calls `finiService_()` itself, and if it
  failed it only logs. **It must never call `System.exit()` there**: called during shutdown,
  `exit` blocks for ever.
- **On `SIGTERM` during a migration the claim is left to the lease.** The hook stops the server
  and telemetry and does not touch the migration. Do not release the claim there (an ordinary
  claim of a released marker runs no orphaned-operation check, so the still-running operation
  would be joined by a second scan), and do not interrupt the init thread (the driver turns an
  interrupt into a `RuntimeException`, which is marked as a failed migration and waits for an
  operator). The cost is one takeover per stop.
- **`QueueHandlerBase.init()` registers no shutdown hook.** `stopServer()` calls `fini()` after
  the server has drained and before telemetry shuts down. The handler's own hook ran beside the
  server's, so the handler stopped while calls were still draining into it, and
  `addShutdownHook()` throws once shutdown has begun, which is where an initialization finishing
  after a `SIGTERM` is. `fini()` also tolerates a null `executorService` (it is created only
  after `init_()` returns). `QueueHandlerBaseLifecycleTest` pins both; the hook test runs a child
  JVM, since a hook cannot be listed.

### The gate and the health service

- **`ReadinessGate` (`common/grpc`) is a `ServerInterceptor` on the service only.** Closed, it
  ends every call `UNAVAILABLE` with `InitializationStatus.describe()` and the call never reaches
  a service implementation whose handler is null. The health service is added unwrapped.
  `UNAVAILABLE`, not the usual OK response carrying an `ExceptionalResult`: it is what retry
  policies read as "retry later" and it needs no per-method response builder. The description
  never names the migration's holder (a pid and host name); that is in the log. It opens once and,
  since #331, closes at most once, when the service leaves; it never reopens.
- **The health service is `GrpcHealthService`, written by hand. Do not replace it with
  `io.grpc.protobuf.services.HealthStatusManager`.** That class is on the classpath and fails at
  first use: grpc-services 1.65.1 is protobuf 3.x generated code, and protobuf-java 4.27.2 has no
  `GeneratedMessageV3.Builder`. Measured: `setStatus()` throws `NoClassDefFoundError` and a
  `Check` ends `UNKNOWN`. It compiles on the server side, so nothing but a running call shows it.
  The same goes for any other generated message in grpc-services (reflection, channelz).
  `GrpcHealthServiceTest` pins the wire bytes against `health.proto`; the marshallers are used by
  both ends of every other test, and two ends agreeing with each other prove nothing.
- **Three health names**: `""` and the service's full name are `NOT_SERVING` until `READY`;
  `liveness` is `SERVING` from the bind. `liveness` exists because a Kubernetes gRPC probe passes
  only on `SERVING`, so a gRPC liveness probe with no service name kills the pod for the whole of
  a migration, which is the incident.
- **All three statuses are set before the server is built**, by `newHealthService()`, so that no
  readiness probe can pass between the bind and the first status. `stopServer()` calls
  `enterTerminalState()` first, which sets every name `NOT_SERVING`, `liveness` included.
- **The terminal state completes every health `Watch`, and a later one is answered and completed
  at once** (PR #333 review; the stock manager leaves them open). `Server.shutdown()` waits for
  open calls and a `Watch` never ends by itself: measured with one watcher connected,
  `stopServer()` took the whole 30 s termination timeout before the handler began to drain,
  which is Kubernetes' default grace period. `testStopDoesNotWaitForAnOpenHealthWatch` and
  `testFailedInitializationExitsWhileAHealthWatchIsOpen` pin this and the `shutdownNow()` above.
  Any other long-lived call still holds the drain for up to 30 s, so `doc/running.md` asks for a
  `terminationGracePeriodSeconds` above the default.
- **`InitializationStatus` (`common/server`) is static on purpose.** The runner sets the phase
  (`STARTING`, `MIGRATING`, `WAITING`) and the result of the startup orphaned-operation check; the
  gate's description and the gauges read it. It describes the database, not a server, so the
  reason `DpTelemetry` avoids statics does not apply.
- **Five gauges, `dp.service` only**: `dp.service.ready`, `dp.service.init.elapsed`,
  `dp.schema.migration.active`, `dp.schema.migration.takeover.enabled`, and (#331)
  `dp.schema.watch.read.age`. The last two record nothing while they have no value (the check's
  result unknown; no watch running). They are registered after `DpTelemetry.init()` and closed
  before `DpTelemetry.shutdown()`.
- **The integration tests still initialize synchronously** (`GrpcIntegrationServiceWrapperBase`).
  `GrpcServerBaseStartupTest` is the only test of the real `start()`. Its cases that assert ports
  are released run without `initForTest()`, because `DpTelemetry.init()` does nothing after it and
  no metrics port would have been bound.

## Leaving Service When the Schema Changes (issue #331)

A serving process re-reads the schema version marker every 5 s (`SchemaWatch`,
`common/mongo/migration`) and leaves when the schema it was started against is being migrated or
has changed. The startup check also waits on a claim at its own version, and the marker records
each claim's target and each migration's start. Operator documentation is the runbook's "The rule"
and "What a running service does when a migration starts" sections, plus "Rolling back". **This
narrows the window for a previous build writing during a migration; it does not close it, and the
rule to stop every service before a schema upgrade stands.** The invariants:

- **The watch leaves on anything but an unclaimed marker at exactly this version with no
  `applyingVersion`**: a claim (failed or not), an `applyingVersion`, a version above or below,
  or no marker (`SchemaWatch.evaluate()`). A failed read changes nothing (a Mongo blip must not
  restart every service at once); `dp.schema.watch.read.age` is how a blind watch shows. The first
  read is immediate, because a claim can land between the startup check and `READY`.
- **Leaving is an exit, not a closed gate.** `GrpcServerBase.leaveService()` (on the watch thread,
  from `READY` only) moves to `SCHEMA_CHANGED`, closes the gate, puts health in its terminal
  state, and calls `shutdownNow()`, which cancels every open call: the gate checks a call once,
  and an ingestion stream never ends by itself. `run()` then drains (`finiService_()`) and exits
  with status 4. Reopening would need a second copy of the startup wait here, and after a
  migration to a newer version would be alive and `NOT_SERVING` for ever.
- **The drain latch.** `leaveService()` creates `drainComplete`; `run()` counts it down after the
  drain, in a `finally`; `stopServer()` in `SCHEMA_CHANGED` leaves the state, does not drain, and
  waits on the latch before closing telemetry. A `SIGTERM` mid-drain would otherwise end the drain
  (the JVM halts when the hooks return) and close the provider under it. **`System.exit()` called
  while a `SIGTERM`'s hooks run blocks**, since the signal handler holds the shutdown lock, so such
  a leave exits 143, not 4. Accepted; do not add a `Runtime.halt(4)`.
- **The watch's start and stop are ordered by the lifecycle lock.** The init thread starts it and
  publishes the field under the lock, only while `READY`, outside the `try` that classifies an
  initialization failure (a watch that fails to start is logged, and the service serves
  unwatched). `stopServer()` takes and nulls the field under the lock and stops it after releasing
  it, before `finiService_()`. **`SchemaWatch.stop()` never interrupts** (it can be called while
  the watch thread is inside `leaveService()`), is a no-op once the watch left by itself, and
  otherwise waits up to 3 s for a read in progress.
- **The read goes to `primary()` with a client-side timeout** (`MongoDatabase.withTimeout`, 2 s,
  `@Alpha` in driver 5.4.0 and used at that one site). A lagging secondary could show a stale
  claim and send every process out at once; a server-side `maxTimeMS` alone does not bound a read
  on a dead connection, since the default socket timeout is infinite.
- **The interval (5 s), read timeout, stop wait and claim quiet period (60 s) are constants,
  coupled across builds.** A newer build's quiet period must outlast an older build's interval
  plus its drain, and it cannot read an older deployment's configuration. The quiet period applies
  after an ordinary claim with something to apply, not after a takeover; the test-seam runner
  constructors default it to 0 and only the production constructor waits it.
- **`claimTargetVersion` is who may hold the claim; no process takes over or releases a claim
  aimed past its own target.** `takeOverClaim()`'s filter carries
  `SchemaVersionMarker.mayBeHeldBy()` (target at or below this build's, or absent with the version
  below it), in the filter because `recordApplied()` does not move the heartbeat and the version
  can change between read and write. The waiter applies the same test first and does not attempt a
  takeover the filter would refuse; that test comes **before** the takeover-cap refusal, whose
  message would otherwise blame a newer build's history on this one. The "above the target" branch
  of `migrateWithClaim()` is reachable only through a hand edit, and refuses **without releasing**.
- **`applyingVersion` is what the data's state is, and only `recordApplied()` removes it.** Set by
  `markApplying()` (holder-fenced, `matchedCount`-checked) before each `apply()`, removed in the
  same update that records the version; a release, a failure mark, a takeover and the manual clear
  all leave it. Unclaimed and above the target, startup refuses at once (finding 5's manual-clear
  route); at or below the target a claim of this build resumes it; unclaimed at the target with
  `applyingVersion <= target` is a corrupt marker and is refused.
- **The startup order is load-bearing** (`establishSchema()`): newer version → refuse; unclaimed
  `applyingVersion` above the target → refuse; current → return; at the target **with a claim** →
  `migrateOrWait()`; below the target → the `runSchemaMigrationsOnStartup` refusal, then
  `migrateOrWait()`; anything else → corrupt. The claim check precedes the disabled-migrations
  refusal, or a claim at the target is refused as "requires migration" against a database already
  at it. **Wait-only mode is used only when migrations are disabled**: with them enabled a claim at
  the target must stay takeable, or a same-build holder that died before releasing is an outage
  until the manual clear.
- **The workers empty the queue before they exit, and the stop cancels what is still open so that
  they can.** A `QueueHandlerBase` worker exits on shutdown only after a poll returns no job, so a
  queued (for ingestion, acknowledged) job and a thread blocked in `enqueueJob` are served; the
  idle teardown bound is still `POLL_TIMEOUT_MILLIS`, and `fini()`'s two 10 s waits stay the outer
  bound. `stopServer()` cancels calls still open after its 30 s wait (`shutdownNow()`, then up to
  5 s) before draining, since a producer streaming into the queue would otherwise keep it full
  until `fini()` interrupted the workers. The resulting stop takes up to ~56 s with a call open;
  `doc/running.md` recommends a 90 s grace period with the arithmetic.
- **The integration tests never start a watch, and must not.** `GrpcIntegrationServiceWrapperBase`
  does not call `start()`, and `MongoTestClient.init()` empties `dp-test` between tests: a watch
  there would see the marker vanish and exit the test JVM. The runner still registers its database
  (`SchemaWatch.register()`, static, last registration wins, cleared by the server before
  `initService_()`); a test that asserts on the registration clears it in `setUp`, because the test
  client's own init registers. `GrpcServerBaseStartupTest` drives the watch through the overridable
  `startSchemaWatch()` and a fake marker source.
- **A test orders a cancellation against the drain by the server's termination, not by the
  service's cancel callback.** gRPC runs `setOnCancelHandler`'s callback on the server's executor,
  and `awaitTermination()` does not wait for it, so the callback can be delivered after
  `finiService_()` has returned. `GrpcServerBaseStartupTest` asserted that order and failed twice
  on CI in its first day. `TestServer.terminatedAtFini` reads `isServerTerminated()` when the drain
  begins; the callback's latch says only that the call was cancelled.
- **`InitializationStatus.SCHEMA_CHANGED` is terminal for the process**, so it leaks between tests:
  every test that drives a leave calls `resetForTest()` in its tear-down.

## Releases

Tagged as `rel-<version>`; `release.yml` builds dp-grpc at the matching tag, runs the full
`mvn verify` against a MongoDB container, and attaches the shaded JAR, a `SHA256SUMS` listing it,
and `SHA256SUMS.cosign.bundle` — a keyless Sigstore signature (`cosign sign-blob`) binding the JAR
to the repo, workflow, tag, and source commit. `README.env` has the `cosign verify-blob`
invocation. Signing landed under #221; releases through 1.16.0 shipped an unsigned `.sha256` whose
recorded `release/`-prefixed path broke `sha256sum -c`. `release-image.yml` signs the container
image by digest (`cosign sign`, #221 PR 2) under its own identity,
`release-image.yml@refs/tags/rel-<version>`; README.env gives each command under its own heading,
and neither verifies the other's artifact.

**cosign is pinned to v3.1.3 in both release workflows and documented as the minimum verifier**
(#303): v3.1.2 and earlier, and v2 before the v2.6.5 backport, have a verify-side identity bypass
(GHSA-fx35-mq7g-6g98), and only the version users verify with protects them, so `README.env` names
a minimum. Dependabot does not track the `cosign-release` input, so bumping the pin is a manual
decision; keep it in step with dp-grpc's and dp-desktop-app's.

**`release.yml` is three jobs, and the OIDC token never shares a job with project code.**
`build` (`contents: read`) runs everything from the repository, the test suite included; `sign`
(`id-token: write`) has no checkout and runs only `sha256sum` and cosign over `build`'s uploaded
artifact; `publish` (`contents: write`) holds no signing token. dp-grpc uses two jobs because its
signing job runs only `mvn package`; here the build job runs a half-hour of tests, every Maven
plugin, and a dp-grpc build from another repo, and `id-token: write` exposes the token-request
credentials to every step of its job. Do not merge `sign` back into `build`. The split does not
stop `build` from tampering with the jar before it is checksummed — it confines the signing
identity to what `build` handed over, for seconds rather than the whole run. `VERSION` crosses
into `sign` as a job output read through step `env:`, never `${{ }}`-spliced into a script, since
on a rehearsal it is POM content.

**`release-image.yml` is two jobs, and the second builds commits, not ref names.** `test`
(`contents: read`) runs the suite and outputs the dp-service commit it checked out and the dp-grpc
ref it resolved, peeled to a commit; `publish-image` (`packages: write`, `id-token: write` — cosign
writes the signature to the registry) checks out that commit and passes that dp-grpc commit as the
`DP_GRPC_REF` build arg, resolving nothing itself. With two checkouts of a ref *name*, a branch or
dp-grpc `main` moving between the jobs would let `needs: test` gate source other than what is
pushed and signed. The same reason is why the `Dockerfile` fetches dp-grpc by ref with **no
fallback** (`git clone --branch` cannot take a SHA, and its old `|| git clone` fallback silently
built dp-grpc's default branch): do not reintroduce one. `needs: test` proves the source passed
`mvn verify`, not that the image was tested: the image is a separate `-DskipTests` BuildKit build.
The gate is `verify` rather than `test` (#250) because the ITs run under Failsafe, which `test`
never reaches — under `test` a dispatched image shipped on unit tests alone.
`test` checks out **`github.sha`, never `github.ref`**, unless a dry run gives a `ref`/`tag` input: the
signing certificate records `github.sha` as the source commit, and a ref name can move after the
run is queued. The #221 PR 2 rehearsal caught exactly that — a certificate naming `b169084` on an
image built from `6ca6c73`. The image signature is an OCI referrer (cosign v3's bundle format,
under ghcr's `sha256-<digest>` fallback tag, since ghcr has no referrers API), so verifying it
needs cosign v3 (v3.1.3 minimum, see above): v2 reports "no signatures found". The ghcr package
is **private** (public packages are disabled at the org level), so the documented pull and verify
need a `read:packages` login.
On a release the dp-grpc ref is strictly the `rel-<version>` **tag** — `release-image.yml`
resolves tags only there, never a same-named branch, which would otherwise build and sign against
an untagged dp-grpc commit — with the same tag-vs-POM check as `release.yml`, and both workflows fail before any build when dp-grpc lacks that tag, naming the
dependency order (dp-grpc is tagged first; #250, from #213 item 7). `release.yml`'s check gives
that message only for `git ls-remote`'s exit 2; any other failure is reported as a failure to
reach dp-grpc, never as a missing tag. Since both workflows run the full `verify` independently
on a release, a flaky IT can publish the jar and fail the image (or the reverse): re-run the
failed jobs, and use the `test-reports` artifact each uploads to see what failed. A publishing
(non-dry-run) dispatch is refused in `test`'s first step when it targets a tag ref, sets the `ref`/`tag` inputs, or resolves its image tag (`image_tag`, else `tag`)
to `latest`/`rel-*`; `publish-image` then re-checks the values it actually uses — the commit must
be `GITHUB_SHA` and a non-release tag must not be `latest`/`rel-*` — before logging in. **Every
signature this workflow makes names the commit it built**: the certificate records `GITHUB_SHA`, so
building any other source on a signing run is a false provenance claim even under an identity the
release verify command rejects (#299 review). Keep the authoritative checks in `publish-image`,
which runs no project code; `test`'s copies only fail fast. Both signing steps retry `cosign` once: #221 PR 1's rehearsal lost
a signing step to a connection reset at Sigstore's timestamp authority.

**`IS_RELEASE` is keyed off the event, not the ref type**, in both release workflows:
`github.event_name == 'push' && startsWith(github.ref, 'refs/tags/rel-')`. A `workflow_dispatch`
can target a tag, so `github.ref_type == 'tag'` does not mean "release" — `release-image.yml` used
exactly that check to move `:latest` (and its dp-grpc ref resolution used it too, until #298's
review). In `release.yml` the expression appears twice, as `build`'s
env and literally in `publish.if` (a job `if:` cannot read `env`); passing it as a `build` output
instead would let the job running project code decide whether publishing happens.

**Rehearse with `gh workflow run release.yml --ref <branch>`, never by pushing a tag.** A
rehearsal builds, tests and signs, takes its version from the POM, and builds against dp-grpc
`rel-<dp-grpc.version>` (falling back to `main`, logged); `publish` is skipped. It signs for real,
leaving a permanent public Rekor entry naming its ref. A dispatch against a **tag** ref is refused
in `build`'s "Derive version" step: its certificate identity would be
`release.yml@refs/tags/rel-<version>`, the release's own, differing only in the workflow trigger.
The published verify command therefore pins both — an exact `--certificate-identity` naming the one
tag being verified (a pattern over any `rel-` tag accepts an older release's genuine signature
substituted for a newer one's) and `--certificate-github-workflow-trigger push` — so the refusal is
defense in depth rather than the only barrier. On a release the same step fails unless the tag
version equals both `project.version` and `dp-grpc.version`: the jar is renamed to the tag's version
regardless of the POM, so an unbumped POM would otherwise ship a signed jar whose name, reported
version, and dp-grpc dependency disagree. Since #221 only a `rel-*` tag push publishes an image — but a push runs the
workflow file **at the tagged commit**, so a tag of any name on a commit from before #221 still
runs the old `'*'` trigger, pushes an image, and moves `:latest`. That is why "never push a tag to
rehearse" is permanent rather than something #221 retired.

Release notes are version-controlled under `doc/release-notes/`, one document per release
(`rel-<version>.md`). A release note is organized by issue ticket rather than by PR, since a ticket
often spans several PRs, and a breaking release leads with an "Upgrading from <previous>" checklist
that calls out silent behavior changes separately from compile errors. Add each new document to the
table in the `## Release Notes` section of `README.md`.

**Notes accumulate in `doc/release-notes/NEXT.md` during a cycle** (adopted from dp-grpc under
#221). A PR that lands a user-visible change adds its own ticket-organized section there, so the
content is written while it is fresh and reviewed in the PR that causes it. At release time
`NEXT.md` is renamed to `rel-<version>.md` and finished — summary, "Upgrading from <previous>",
breaking-release framing — because only then is it known what the release contains. `NEXT.md`
carries its own "Cutting the release" checklist.

**Never name a version before the tag exists.** `release.yml` resolves the notes path strictly from
`GITHUB_REF_NAME`, so a file committed as `rel-<guess>.md` is both stranded and a failed
release-notes check on whatever tag does ship. For the same reason a section in `NEXT.md` must not
assert what *else* the release contains — a sibling ticket merging later falsifies it silently.

`release.yml` publishes `doc/release-notes/rel-<version>.md` as the GitHub release body via
`body_path`, and **the notes must be on the tagged commit**: write and merge them *before* pushing
the `rel-*` tag. The workflow checks for the file immediately after deriving the version rather than
leaving it to `action-gh-release` — here the build runs a MongoDB container and a full `mvn verify`,
so an unchecked missing-notes failure would surface only after several minutes of work, with the
release already half-published. Retagging is the only fix once the tag is pushed.

**The notes are checked, not just reviewed** (#305): `.github/scripts/check-release-notes.py` runs
in CI on every PR over every `rel-*.md` and `NEXT.md`, and again in `release.yml`'s "Verify release
notes exist" step on the tagged file. A rehearsal checks all of them and only warns, so drafts in
progress do not block rehearsing the build; a release fails. A `rel-*.md` may have no relative links
and no `rel-<version>` or `<previous>` placeholder (a bare `<version>` in prose is allowed), its
`osprey-dcs` blob/tree links must be pinned to its own tag (or a full commit SHA), and each
`--certificate-identity` and `ghcr.io/osprey-dcs/dp-service:rel-…` reference must name its own tag;
an identity is checked where present but not required, since 1.16.0 and earlier are unsigned.
`NEXT.md`'s links stay on `main`, and their paths and anchors must exist in the tree, so renaming a
heading one points at fails that PR. Every `rel-*.md` except the highest version is already released
and skips the path and anchor checks. The rules are osprey-dcs/data-platform#98 and the script's docstring.
The script is a verbatim copy of dp-python-lib's: change only its configuration block, and port rule
changes by copying the file from there. It lives at the same path in all five repos.

## Continuous Integration
- **GitHub Actions**: `.github/workflows/ci.yml`, one job, `build-and-test`
- **Multi-Repository Setup**: builds dp-grpc `main` before dp-service (the release builds against
  the matching dp-grpc tag instead, so a green CI run does not prove a green release build)
- **Triggers**: PRs to `main`, and pushes to `main`
- **Gate**: `mvn -B verify` — every unit *and* integration test runs on every PR (#250); it blocks
  the merge only once the ruleset requires `build-and-test` (below)
- **Services**: MongoDB 8 from `docker-compose.yaml`, started with `docker compose up -d --wait`
- **Artifacts**: compose logs and `docker ps` output, plus `target/surefire-reports` and
  `target/failsafe-reports`, uploaded on every run including failures

**Concurrency is keyed differently for PRs and pushes, and both halves are load-bearing.** PR runs
group on `github.ref` (`refs/pull/<n>/merge`) and cancel their superseded run; `github.head_ref` is
only the branch name, which two fork PRs can share. Push runs group on `github.sha`, so they never
share a group: a group holds one running and one *pending* run and a newer pending run replaces an
older one even with `cancel-in-progress: false`, which would leave a middle merge untested — the
combined-merge breakage the push trigger exists to catch.

**The job id `build-and-test` is the contract with the `main` ruleset**, whose required status
check matches it by name (added by #250 Task 7, after the `verify` switch ran green on `main`;
until then the suite runs on every PR but does not block a merge). Renaming a *step* is safe;
renaming the job leaves the rule waiting on a check that never reports, and every PR sits pending.
Change the ruleset in the same change.

**The worker poll timeout is what bounds integration-test teardown.** Idle `QueueHandlerBase`
workers check `shutdownRequested` only between polls, and `fini()` waits for all of them, so each
handler's shutdown takes up to `POLL_TIMEOUT_MILLIS`, four handlers per test. At the former 1 s this
was ~4 s of every test and most of the suite's run time (26 minutes at `rel-1.16.0`); at 100 ms the
full `verify` runs in about 5½ minutes locally and 6½ on CI (the `mvn verify` step; about 8 for
the whole job). **If the suite gets slow, check this first**, before reaching for `@BeforeClass`
fixtures (which give up per-test database isolation) or a curated IT subset (which silently drops
coverage from the gate). Do not replace the poll with `shutdownNow()`, which interrupts in-flight
jobs `fini()` lets finish, or with a sentinel job, which adds a second `requestQueue.put` site.

**The three jobs that start MongoDB are pinned to `ubuntu-22.04`, not `ubuntu-latest`:** `ci.yml`'s
`build-and-test`, `release.yml`'s `build`, and `release-image.yml`'s `test`. MongoDB refuses to start
on kernels it treats as affected by the 6.19 `rseq` change (SERVER-121912). The check was narrowed to
6.19 through 7.0.13 (SERVER-125742, 8.0.30), but it reads the base version, and Ubuntu's runner
kernels report `7.0.0-*-azure` whatever their patch level (SERVER-136848), so both `ubuntu-24.04`
and `ubuntu-26.04` are blocked; `ubuntu-22.04` is on 6.8. **Check a runner image's current kernel
before moving to it** (the `Ubuntu*-Readme.md` on `actions/runner-images` `main`, not a dated tag):
pinning `ubuntu-24.04` looked right from an October image and failed, because GitHub updates the
kernel within a release label. The failure surfaces as `container dp-mongodb is unhealthy`, which
reads like a slow start, but re-running cannot help; the fatal line is in the compose logs the step
prints. Lift the pin once MongoDB accepts the newer runner kernels. The other release jobs do not
start MongoDB and stay on `ubuntu-latest`.

**This pin has a deadline.** `ubuntu-22.04` is deprecated (actions/runner-images#14254): brownouts
fail its jobs on 2027-03-23, 03-30, 04-06 and 04-13, and it is retired on 2027-04-17, after which
the required `build-and-test` check cannot run and every merge blocks. CI stays on MongoDB 8.0
deliberately, because that is the tested version and the one the primary deployment runs, so
swapping the image to get off the pin is a decision about the server version, not a CI cleanup. An
8.0 release that reads Ubuntu's real kernel version would lift the pin with no version change.
Failing that, 8.2 is the candidate: the 8.2.7 and 8.2.12 binaries do not contain the startup block,
but that does not show they are unaffected, since the known failure is a crash about 60 seconds in,
so it must pass the full suite on the unpinned runner first.

### Vendored dependency: `cisd:jhdf5` (do not remove)

`cisd:jhdf5` and its support library `cisd:base` are **not on Maven Central**; their only public
host is `maven.scijava.org`. Both jars and POMs are committed under `third-party/cisd-jhdf5/` and
`third-party/cisd-base/`, and `third-party/install-vendored.sh` installs them into the local Maven
repository before dp-service builds on **every** build path: a step in `ci.yml`, `release.yml` and
`release-image.yml`, and a `RUN` in the `Dockerfile`'s builder stage, which cannot see the runner's
`~/.m2`. Deleting either directory breaks all four; a new build path needs the same step.

Before #250 Task 4 only CI had the step, so a release depended on SciJava being up, and only jhdf5
was vendored: `cisd:base` had kept resolving during the outage below, so CI still needed SciJava
for it. A Docker build with `--add-host maven.scijava.org:127.0.0.1` failed on `cisd:base` until
that was vendored too.

**CI enforces the independence rather than trusting anyone to re-run that build:** `ci.yml`'s
"Block maven.scijava.org" step points the host at loopback in `/etc/hosts` for the whole job, so
`mvn verify` (every plugin included) must resolve without it. The `sci-java` repository stays in
`pom.xml` — Maven falls through a refused connection to Central, and developers with an empty
`~/.m2` still resolve — so the block fails exactly one thing: a new SciJava-only dependency, which
must then be vendored and added to `install-vendored.sh`. Do not remove the block to "fix" such a
failure. `release-image.yml`'s install step alone is guarded by an existence check, because a manual
dispatch can build a ref older than the script.

This exists because on 2026-08-27 SciJava began returning **503 for JAR downloads while still
serving POMs**, making the dependency unresolvable with no Central fallback. The host has since
recovered, which is *not* a reason to remove the vendored copy: GitHub Actions caches are **scoped
per ref**, so a PR branch can read only its own caches and the default branch's. Every cache in this
repo was created on a `refs/pull/NNN/merge` ref and none on `main`, meaning no PR can reuse another
PR's cache — every PR was resolving this jar from the network, and a single-host dependency with no
mirror will break CI again the next time that host has trouble.

The failure reads like a transient outage ("could not transfer... 503"), so the tempting response is
to re-run the job. That does not help; it only passes if the run happens to restore a cache.

`third-party/cisd-jhdf5/README.md` records the checksums, the Apache-2.0 licensing (the POM declares
`<distribution>repo</distribution>`, permitting redistribution), and the two conditions under which
this may be removed — jhdf5 reaching Central, or the project dropping the HDF5 export path.
