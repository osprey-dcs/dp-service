# dp-service #331: a running service leaves service when the schema is being migrated

## Overview

A schema migration changes stored data, and every build reads and writes the shape its own
`SCHEMA_VERSION` describes. Today that version is checked only when a process starts. A process
already serving when a newer build begins migrating keeps reading and writing for the whole
migration, and nothing reports it. Under a Kubernetes `RollingUpdate` this is the normal case,
not a mistake: the old pod serves until the new pod is ready, and the new pod is ready only after
its migration.

This ticket makes every Mongo-backed service:

- read the schema version marker every few seconds while it serves;
- **leave service** when the marker shows a migration claim, a version other than its own, or no
  marker at all: report `NOT_SERVING`, cancel every open call, drain its handler, and exit with a
  dedicated status, so that its restart goes through the startup check;
- at startup, wait on a migration claim even when the recorded version is its own, and never take
  over or release a claim that targets a newer schema than its own.

The migrating process also waits a fixed quiet period after it claims, before it writes anything,
so that running processes of this build or later have stopped first.

The ticket is for operators upgrading across a schema change, and for the data. It narrows the
exposure but does not remove it, and the documented procedure (stop every service, then upgrade)
remains the rule. Follow-on to #293; part of osprey-dcs/data-platform#103.

## Background: triage findings

The ticket was AI-drafted and marked as untriaged. Triage read it against the code at `307d098`.
Nothing here has been measured against a running system yet; that is Task 9. **The issue
description has been updated to match this section.** Its original wording is noted where a
finding contradicts it.

### Premises that hold

- **The version is checked only at startup.** `SchemaMigrationRunner.run()` is called only from
  `MongoSyncClient.runSchemaMigrations()` (`MongoSyncClient.java:243`), which `MongoClientBase.init()`
  calls (`MongoClientBase.java:512`). Nothing reads the marker once a process is `READY`.
- **The marker is cheap to poll.** `SchemaVersionMarker.read()` (`SchemaVersionMarker.java:141`)
  is one `find` by `_id`. Its `MarkerState` already carries `version`, `migrating`, `claimToken`,
  `heartbeatSeq` and `migrationFailed`.
- **`IngestionStreamGrpcServer` has no Mongo client.** Nothing under `ingestionstream/` references
  Mongo. It has no marker to watch.
- **The startup check refuses a newer schema** (`SchemaMigrationRunner.java:287`), and so does a
  waiter that sees the version pass its target (`:507`).
- **Each Mongo-backed process runs the runner twice.** Ingestion builds a `MongoSyncIngestionClient`
  and a `MongoSyncQueryClient` (`MongoIngestionHandler.java:45`), annotation builds a
  `MongoSyncAnnotationClient` and a `MongoSyncQueryClient` (`MongoAnnotationHandler.java:76`), and
  query builds one (`MongoQueryHandler.java:60`). The watch belongs to the process, not the client.

### 1. #293's gate opens and cannot close

The original draft said the service would stop "through the mechanism #293 adds". `ReadinessGate`
only opens: it has `open()` and no reverse, and its Javadoc says it "opens once and stays
installed for the life of the process" (`ReadinessGate.java:26`). `GrpcServerBase` can leave
`READY` only for `STOPPING` (`GrpcServerBase.java:49`). `GrpcHealthService.setStatus()` works after
`READY`, but nothing calls it there. So this ticket needs a new lifecycle state and a new shutdown
path. The health service and the gate are reused, but not as they stand.

### 2. Restarting on a claim reaches the old build serving, not a refusal

The original draft said that exiting under a supervisor "restarts into the startup check, which
refuses a newer schema and exits again". That holds once the newer build has *recorded* a newer
version. Until then the marker reads `version == N, migrating: true`, and for a build with target N
`establishSchema()` returns "schema version N is current" (`SchemaMigrationRunner.java:282`) before
it looks at the claim. A process that exits on seeing the claim therefore restarts, passes the
check, serves, sees the claim and exits again, for the length of the first migration, which is
hours on the customer archive. The startup check must change whichever response is chosen (D4).

### 3. The gate does not stop ingestion

`ReadinessGate` is an interceptor and checks a call once, when it starts. `ingestDataStream` and
`ingestDataBidiStream` (`IngestionServiceImpl.java:260,266`) are long-lived. A producer holds one
open for hours, and every request it sends is enqueued through `handleIngestionRequest()`
(`:271`). Closing the gate alone would leave every connected producer writing through the
migration. Open calls must be ended (D2).

### 4. The example in the ticket's Background is out of reach

The ticket gave as its known case a pre-#232 ingestion process writing after v5 has seeded
`pvStats`. Such a process is 1.16.0 or earlier, and the ticket's own Limits section says those
processes cannot be changed. The ticket protects migrations from v6 on (#198 is the likely first),
in upgrades that start from a build carrying it.

### 5. An older build can take over, and release, a newer build's claim

Found during triage. The bug is pre-existing, in #292's code, which is merged but not released.
`takeOverClaim()` does not filter on version (`SchemaVersionMarker.java:319-326`). `migrateWithClaim()`
treats a returned `fromVersion == targetVersion` as "the previous holder recorded its last
migration and stopped before releasing", so it applies nothing and releases the claim (Javadoc at
`SchemaMigrationRunner.java:707`). That reasoning assumes the holder had the same target.

The sequence: a build with target N starts while the database is below N and waits. A build with
target N+1 holds the claim, records N, and dies partway through N+1. Once the orphaned operations
end, the older waiter takes over at N, releases, and serves data partly migrated to N+1. The
marker does not record a claim's target, so no process can tell that claim apart from a same-build
holder that died between its last `recordApplied` and its release. Finding 2 is the same gap seen
from a process that starts at N.

### 6. "Same-version claim" is two questions

The ticket asked about a claim held by a process of the same build. The answer depends on whether
the process seeing the claim is running or starting.

- **A `READY` process sees only foreign claims.** It became ready when the marker read
  `migrating: false, version == SCHEMA_VERSION`, and no build claims at its own target
  (`claimForMigration` is reached only below the target). So any claim it sees later belongs to a
  newer build, or follows an operator rewinding the marker. For a running process, "claim seen"
  and "newer version seen" are the same event at two times.
- **A starting process at `version == target` cannot tell** a newer build's claim from a same-build
  holder that died before releasing (finding 5). D5 makes that decidable.

### 7. The drain is small, and not draining loses acknowledged data

The request queue holds one job (`QueueHandlerBase.MAX_QUEUE_SIZE = 1`), and the default worker
count is 7 per handler (`application.yml`). Ingestion acknowledges on enqueue. So a drain is at most
eight jobs per handler, and exiting without one loses requests the producer has already been told
succeeded. An annotation export runs as one job and can take minutes. It writes a file and reads
`buckets`, and the drain waits for it.

## Design decisions

### D1. What the watch reacts to

One read of the marker every `SCHEMA_WATCH_INTERVAL_MILLIS` (5 s), on a daemon thread per process
started when the server becomes `READY`. Its result is classified by a pure function,
`SchemaWatch.evaluate(MarkerState, int targetVersion)`:

| Marker | Result |
|---|---|
| present, `migrating: false`, `version == target` | unchanged |
| `migrating: true`, any version, failed or not | **leave**: a migration is in progress |
| `version > target` | **leave**: migrated past this build |
| `version < target` | **leave**: the marker was rewound or the database restored; the restart migrates |
| absent | **leave**: the database was replaced or the marker deleted; the restart re-probes |
| read failed | no change (D6) |

All four leave conditions get the same response (D2). There is no reason to treat them
differently. In every case this process can no longer show that the schema matches its binary,
and the startup check is what decides whether it may serve again.

The interval is a **constant**, not configuration. A newer build's quiet period (D3) has to outlast
an older build's interval, and a newer build cannot know an older deployment's configured value.
Five seconds is one indexed read by `_id` per process. Against a sharded cluster the marker
collection is unsharded, so it is one round trip to its primary shard.

*Rejected:* a change stream on `serviceMetadata`. It needs a replica set (the primary deployment
has one, but a standalone dev database does not), adds resume-token handling, and buys a few seconds
on a path where D3 already absorbs the interval.

### D2. Leaving service is an exit, after the open calls are cancelled and the handler drains

On a leave result the watch calls `GrpcServerBase.leaveService(reason)`, which:

1. moves `READY` → `SCHEMA_CHANGED` under the lifecycle lock (a new state, terminal like `FAILED`);
2. closes the gate (new `ReadinessGate.close()`), with a description saying why;
3. calls `health.enterTerminalState()`: every name `NOT_SERVING`, every `Watch` completed;
4. calls `server.shutdownNow()`, which cancels every open call (finding 3) and refuses new ones;
5. releases `run()`. `run()` finds `SCHEMA_CHANGED`, calls `finiService_()` (the drain), closes
   the gauges, shuts telemetry down, and calls `exitProcess(EXIT_STATUS_SCHEMA_CHANGED)` (4).

The restart goes through the startup check, which, with D4, waits `NOT_SERVING` while the claim
lasts. It then serves again if the claim was released at the same version, or refuses with
status 1 once the version has passed it. Under Kubernetes the old pod is restarted in place,
reports `NOT_SERVING` (liveness passes on the `liveness` name), and is replaced once the rollout
completes. That is the visible, correct end state: this build cannot serve that schema.

The steps are in that order for the reasons #293 gave for its own shutdown: health first, so that
load balancers drop the endpoint while there is still a handler; `shutdownNow()`, not `shutdown()`,
because `shutdown()` waits for open calls and an ingestion stream never ends by itself.

**The drain runs.** Not draining loses acknowledged ingestion (finding 7). Draining writes at most
one job per worker plus one, and that is no more than the poll window already allows. It is also
what the documented SIGTERM path does. A cancelled query stream ends early through the existing
`OutboundReadinessGate` cancellation check. An export in progress runs to completion.

**A distinct exit status (4).** Status 1 means "initialization failed" and 3 means "fatal error";
an operator reading a restart count should be able to tell "the schema moved under me" from both.
`exitProcess()` is the existing overridable seam.

*Rejected: stay up `NOT_SERVING` and reopen if the claim clears.* That needs a second copy of the
startup wait (sign-of-life deadline, failed-claim handling, refusal on a newer version) in the
serving state, plus a handler that pauses and resumes. After a migration to a newer version it is
also the anti-pattern #293 names: alive and `NOT_SERVING` for ever, invisible to a supervisor that
does not probe readiness. Exiting keeps a single authority, the startup check.

*Rejected: halt without draining.* It loses acknowledged writes to save a handful of writes that
the poll window already admits.

### D3. The migrator waits a quiet period after an ordinary claim

After `claimForMigration()` succeeds, and before the first `apply()`, the migrator waits
`CLAIM_QUIET_PERIOD_MILLIS` (30 s) with its heartbeat running and `InitializationStatus` in
`MIGRATING`. That is six watch intervals: every running process of a build carrying this ticket has
seen the claim, cancelled its calls and stopped enqueuing before the first migration write.

It applies only to an ordinary claim. A takeover follows at least `staleAfter` (60 s) without a
heartbeat, by which time every watcher has long since left. A fresh stamp migrates nothing. Thirty
seconds against a migration that takes hours costs nothing that matters. The period is a constant
because it is coupled to D1's.

This narrows the window rather than closing it. A process that is partitioned from Mongo, paused,
or slower than 30 s to drain still writes during the migration, and so does any 1.16.0 process.
The docs say so (Task 8).

*Rejected for this ticket: a registry of live instances that the migrator waits on.* It would give
a real ordering for builds carrying it: each process heartbeats a document, and the migrator waits
until no older build's document is live. But an entry left by a killed process would hold up every
migration until it expired, which needs the staleness logic #292 built for the claim, a second
time. That cost is out of proportion to the residual window D3 leaves, and the registry can be its
own ticket if the residual is ever shown to matter.

### D4. The startup check waits on a claim at its own version

`establishSchema()` returns "current" only when `version == target` **and** `migrating` is false.
A claim at `version == target` goes to `migrateOrWait()`, which already handles it correctly
except for the takeover (D5). Its first test (`!migrating && version == target` → return) is the
right completion, `version > target` already refuses, and `migrationFailed` already refuses. That
last one is right here: a newer build's failed migration leaves data partway into a schema this
build does not know.

A claim from a newer build that no process takes over ends this waiter at the sign-of-life deadline
(five minutes after the last heartbeat). It then exits 1, restarts, and waits again, `NOT_SERVING`
throughout with the reason in the log. A slow loop that never serves is the right outcome for a
database whose migration nobody of the newer build is completing.

### D5. The claim records its target version; no process takes over a claim aimed past its own

`claimForMigration()` and `takeOverClaim()` set a new marker field, `claimTargetVersion`, to the
claimant's `SCHEMA_VERSION`. `releaseClaim()` unsets it. `MarkerState` gains
`Integer claimTargetVersion`.

- `takeOverClaim()` adds `claimTargetVersion` absent or `<= targetVersion` to its filter, and the
  waiter does not attempt the takeover otherwise. It keeps waiting under D4's deadline and logs
  once that the claim belongs to a newer build. This fixes finding 5.
- With the field absent (a claim written by a build of #292 without this ticket), the waiter
  refuses a takeover when the recorded version is already `>= targetVersion`. That is the
  ambiguous case of finding 5. Below the target it keeps #292's behavior, because there the
  previous holder's work up to this build's target is the same either way.
- `migrateWithClaim()`'s "apply nothing and release" branch stays. With the filter in place it is
  reached only for a same-or-older target.

This is a field on the service marker, not a data migration, and `SCHEMA_VERSION` stays 5. The
manual claim clear in `doc/runbooks/schema-migration.md` must unset the field as well (Task 8). A
leftover value would only be overwritten by the next claim, but the documented clear should leave
the marker exactly as a release does.

**Shipping order.** #292 is merged but unreleased. If this ticket ships in the same release, every
lease-format claim in the field records its target, and the "absent" rule covers only dev builds
and 1.16.0's tokenless claims, which are never taken over anyway.

### D6. A failed read changes nothing, and a gauge says how long the watch has been blind

A failed read is logged at `warn` (the first in a run of failures with its trace, then once a
minute) and otherwise ignored. It is not read as "changed": a Mongo blip would otherwise restart
every service at once, into a startup that fails while Mongo is down. It is not read as "unchanged"
indefinitely either. The new gauge `dp.schema.watch.read.age` (seconds since the last successful
read, attribute `dp.service` only) makes a blind watch visible, and `doc/metrics.md` gives the
alert.

During an outage the data path fails too, so requests are already erroring. The case the gauge
exists for is a marker read that fails while data reads succeed (a role missing `find` on
`serviceMetadata`). That shows at startup as well, since startup reads the same marker.

*Rejected:* exiting after N failed reads or a fixed time. It turns a database outage into a restart
storm across every service, and buys nothing the gauge does not.

### D7. The watch is started by `GrpcServerBase`, from a database the runner registered

`GrpcServerBase` knows nothing about Mongo, and the clients are built inside three handlers'
`init_()` (the reason #293 D1 gave for not splitting them). So the runner records the database it
just verified in a static holder, `SchemaWatch.verifiedDatabase()`, at the end of a successful
`run()`. `GrpcServerBase` clears the holder before `initService_()` and reads it in `becomeReady()`.
If it is non-null, the watch starts with that database and `SCHEMA_VERSION`. If it is null, there
is no watch (`IngestionStreamGrpcServer`).

The static is justified as `InitializationStatus` is (#293 D7): it describes the database, not a
server. Clearing it before `initService_()` stops a server picking up a registration left by an
earlier one in the same JVM.

**The integration tests never start a watch, and that is required, not incidental.**
`GrpcIntegrationServiceWrapperBase` does not call `start()`, and `MongoTestClient.init()` empties
`dp-test` between tests. A watch running there would see the marker vanish and exit the test JVM.
`GrpcServerBaseStartupTest` drives the watch through an injectable source (Task 7).

The watch is stopped first in `stopServer()` and in `leaveService()`, before `finiService_()`
closes the client whose database it reads.

### D8. A new migration must say what a write from the previous build does during it

D3 leaves a window, so a write from the previous build can land while a migration runs: from a
process slower than the quiet period, from a 1.16.0 process, or from the drain. The #292 rule
already requires each migration to be safe beside a displaced holder of its own build. This adds a
requirement to its Javadoc: say what a previous-build write landing mid-migration does, and either
tolerate it (filter on the state read, or make the write monotone, as v2/v3 now do) or name it as
the reason the release note must insist on stopping services first. The requirement goes in
CLAUDE.md beside the idempotence rule (Task 8).

## Implementation tasks

### Task 1. `ReadinessGate`

Add `close()` (sets the volatile false). Update the class Javadoc: the gate opens once and closes at
most once, on leaving service. No other change; the description supplier is already read per call.

### Task 2. `InitializationStatus`

Add phase `SCHEMA_CHANGED`, set by `leaveService()`, so that `describe()` gives the gate's reason
("service is leaving: the database schema is being migrated or has changed; see the log"). The
reason must not name the holder (a pid and host, as #293 decided). Keep `setStarting()`
from overwriting it: once set it is terminal.

### Task 3. `SchemaWatch` (new, `common/mongo/migration`)

- `evaluate(MarkerState, int target)`: the pure classification of D1, returning a result with a
  human-readable reason.
- The static holder `register(MongoDatabase)` / `verifiedDatabase()` / `clear()` (D7).
- A watcher: a single-thread `ScheduledExecutorService` with a daemon thread
  `dp-schema-watch-<service>`, at `SCHEMA_WATCH_INTERVAL_MILLIS`. Each tick is under
  `catch (Throwable)`; a fatal one (`QueueHandlerBase.isFatal`) halts with status 3, as everywhere
  else. The tick calls a `Consumer<String>` on the first leave result and stops itself. It tracks
  the last successful read for the gauge, and logs failures per D6.
- A test seam taking the interval and a `Supplier<MarkerState>` in place of the database.

### Task 4. `SchemaVersionMarker` and `SchemaMigrationRunner`

- Marker: `FIELD_CLAIM_TARGET_VERSION`. Set it in `claimForMigration()` and `takeOverClaim()` (both
  take the target), add D5's condition to `takeOverClaim()`'s filter, unset it in `releaseClaim()`,
  and read it into `MarkerState`.
- Runner: `establishSchema()` returns early only when `!migrating` (D4). In `migrateOrWait()`, skip
  the takeover attempt when D5 refuses it and log that once per token. After an ordinary claim,
  wait `CLAIM_QUIET_PERIOD_MILLIS` before `applyPending()`: interruptible, inside the heartbeat's
  `try`, and through the existing test-seam constructor. At the end of a successful `run()`, call
  `SchemaWatch.register(database)`.
- Update the class Javadoc and `migrateWithClaim()`'s on the "apply nothing and release" branch.

### Task 5. `GrpcServerBase`

- Add `Lifecycle.SCHEMA_CHANGED` and `EXIT_STATUS_SCHEMA_CHANGED = 4`. Document the transitions in
  the class comment: `READY` → `SCHEMA_CHANGED` by the watch, terminal, and never overwritten by
  `stopServer()`, `blockUntilShutdown()` or the shutdown hook.
- Clear `SchemaWatch` before `initService_()`. Start the watch in `becomeReady()` *after* the move
  to `READY`, under the same rule as #293: nothing thrown there may turn a ready server into a
  failed initialization. A watch that fails to start is logged and the server serves unwatched,
  which is the behavior before this ticket.
- `leaveService(reason)`: D2's steps 1–4, with the log call at `error` under its own
  `catch (Throwable)` and the shutdown in a `finally`, the same shape as `failInitialization()`.
- `run()`: in `SCHEMA_CHANGED`, `finiService_()` then the existing close/shutdown/exit sequence
  with status 4. `blockUntilShutdown()` must not call `finiService_()` for `SCHEMA_CHANGED`, since
  `run()` does. `stopServer()` (reached through the hook that `System.exit` runs) leaves the state
  alone and does not call `finiService_()` again. It is idempotent, but a second call should not be
  relied on.
- Stop the watch first in `stopServer()` and `leaveService()`.
- An overridable `schemaWatchSource()` seam for the test (D7).

### Task 6. `DpMetrics`

Add `dp.schema.watch.read.age` (unit `s`, attribute `dp.service`), registered with the other
gauges in `registerGauges()`. It reports nothing while no watch is running.

### Task 7. Tests

Each regression test is first run against the unfixed code and must fail there (the repo's
practice).

- **`SchemaWatchTest`** (unit): every row of D1's table, including `migrating` with
  `migrationFailed` and the read-failure path; the watcher stops after the first leave; a throw
  inside a tick does not end the watcher.
- **`SchemaMigrationLeaseTest`**, against `dp-test`:
  - startup at `version == target` with a live claim waits, then serves when the claim is released
    at that version, and refuses when the version advances (finding 2);
  - **finding 5's regression:** an older waiter does not take over a stale claim whose
    `claimTargetVersion` is above its target, and does not release it. Also the absent-field case
    at `version >= target`;
  - `claimTargetVersion` is written on claim and takeover and unset on release;
  - no migration operation runs before the quiet period has passed (shortened through the seam).
    The existing lease tests need the seam set so they do not each gain 30 s.
- **`GrpcServerBaseStartupTest`**, through the real `start()` and a fake watch source:
  - on a leave result, health is `NOT_SERVING` on all three names, an open server-streaming call is
    cancelled, `finiService_()` runs once and before `exitProcess(4)`, and a new call is refused;
  - an open health `Watch` does not hold the exit (the #293 PR #333 case, again);
  - the shutdown hook run by the exit does not overwrite `SCHEMA_CHANGED` or drain twice;
  - a server with no registered database starts no watch.
- **`SchemaMigrationRunnerTest`**: the registration happens on every successful path (fresh stamp,
  current, migrated, waited) and on no failing one.

### Task 8. Documentation

- `doc/runbooks/schema-migration.md`: what running services of this build now do during an
  upgrade, the quiet period, exit status 4, why step 2 (stop every service) is still the rule (D3's
  residual window and 1.16.0 processes), and `claimTargetVersion` in the manual clear.
- `doc/running.md`: exit statuses 1, 3 and 4, and what a supervisor should make of a restart loop
  on 1 after a 4.
- `doc/metrics.md`: the new gauge and an alert on it.
- `doc/release-notes/NEXT.md`: a section for #331. If it ships beside #292, it is also the fix to
  #292's takeover (finding 5), stated as such rather than as a change in behavior.
- `CLAUDE.md`: a section of invariants (the watch's triggers, exit not gate, the constants coupled
  across builds, the ITs never start a watch, the claim's target and the takeover filter), and D8's
  rule beside "Every migration must be idempotent". Correct #293's statement that the gate "opens
  once".

### Task 9. Measure before merge

Following the repo's practice of checking behavior against a real system before relying on it,
with the shaded jar and a throwaway `mongo:8.0`:

1. An ingestion service serving an open `ingestDataStream`. Set `migrating: true` on the marker
   with `mongosh`. Record what the producer receives and when, that no request after the cancel is
   persisted, the exit status, and that the restart waits `NOT_SERVING`, then serves when the claim
   is cleared.
2. The same with a long `querySamplesStream` and with an export in progress, recording the drain
   time.
3. A newer-target claim left stale, with an older build waiting: it must not take over (finding
   5), checked on the real marker rather than only in the unit test.

If (1) shows that a cancelled stream's requests already in flight on the gRPC thread can still be
enqueued after `shutdownNow()`, D2 needs a handler-side refusal as well. Record it as a departure.

## Out of scope

- A standalone migration entry point (Kubernetes Job or Helm hook), as in #293's out-of-scope list.
- The instance registry of D3's rejected alternative; ticket it if the residual window is ever
  shown to matter.
- Protecting 1.16.0 or earlier processes: they cannot be changed (finding 4).
- `IngestionStreamGrpcServer` reacting when the ingestion service it subscribes to leaves: its
  subscriptions end with an error, as on any ingestion restart.
- The async client (`MongoAsyncClient`), which skips the version check altogether and is off every
  production path (CLAUDE.md, The async client skips the version check).
- Making existing migrations v1–v5 tolerate previous-build writes: they ran in a release where the
  procedure was the only control, and D8 applies from v6 on.

## Dependencies and sequencing

- **#293 (merged)** supplies the health service, the gate and the lifecycle this extends.
- **#292 (merged, unreleased)** contains finding 5. Ship this ticket in the same release as #292 if
  possible: every lease-format claim in the field then records its target (D5). If it misses that
  release, the absent-field rule covers the claims written in between.
- **Protection begins one upgrade after the release carrying this ticket.** The watch must be in
  the build being upgraded from, and the quiet period and claim target in the build being upgraded
  to. A v6 migration (#198 or other) released *together with* this ticket is not protected on that
  upgrade; the release note must say so.
- No dp-grpc change. No schema migration; `SCHEMA_VERSION` stays 5. No new configuration keys: the
  interval and quiet period are constants (D1, D3).
- Task 4 and Task 5 depend on Task 3. Task 1, Task 2 and Task 6 are independent. Task 9 must be
  done before merge and can change D2.
