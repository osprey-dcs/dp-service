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
- **leave service** when the marker shows a migration claim, a migration started and not
  recorded, a version other than its own, or no marker at all: report `NOT_SERVING`, cancel every
  open call, drain its handler, and exit with a dedicated status, so that its restart goes through
  the startup check;
- at startup, wait on a migration claim even when the recorded version is its own, never take
  over or release a claim that targets a newer schema than its own, and never serve a database on
  which a newer migration was started and not completed.

The migrating process also waits a fixed quiet period after it claims, before it writes anything,
so that running processes of this build or later have stopped first. Each migration's start is
recorded on the marker before its first write, and that record survives a release or a manual
clear, so a migration left partway is visible to every later process.

**This narrows the exposure; it does not remove it, and the documented procedure stays the rule:
stop every service before an upgrade that changes the schema, whatever this implementation does.**
The runbook says so in those terms (Task 8). The mechanism here is for the upgrade where that was
not done — a rolling update, a forgotten instance, a supervisor that restarted something — and the
residual windows it leaves are listed in D3 and in the runbook.

The ticket is for operators upgrading across a schema change, and for the data. Follow-on to
#293; part of osprey-dcs/data-platform#103.

## Background: triage findings

The ticket was AI-drafted and marked as untriaged. Triage read it against the code at `307d098`,
and the handler drain was re-checked at `4e4e851` (findings 7 and 8). Nothing here has
been measured against a running system yet; that is Task 9. **The issue description has been
updated to match this section.** Its original wording is noted where a finding contradicts it.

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

**The manual claim clear reaches the same state by another route.** After the
same partial N+1, an operator following the runbook clears the claim; every older-build waiter at
N then reads `migrating: false, version == N` and serves. Anything recorded only for the claim's
lifetime is gone by then. What is missing is a record of the *data's* state — that migration N+1
was started and not completed — and that is what D5 adds alongside the claim's target.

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

### 7. The handler drain drops the queued job, and is bounded at about 20 s

It is natural to assume that a drain writes at most one job per worker plus one, and that an
export in progress runs to completion. Neither holds:

- **The queued job never runs.** `QueueWorker.run()` tests `shutdownRequested` before every poll
  (`QueueHandlerBase.java:222`). Once `fini()` sets it, each idle worker exits without polling, and
  the one job in `requestQueue` (`MAX_QUEUE_SIZE = 1`) is abandoned. Ingestion acknowledges on
  enqueue, so that job is an acknowledged request that is never persisted. This is pre-existing,
  and the SIGTERM path (`stopServer()` → `finiService_()`) loses it today.
- **A gRPC thread blocked in `enqueueJob` stays blocked.** `requestQueue.put()` (`:80`) waits for
  space. After the workers exit nothing takes the queued job, so a thread that was enqueuing when
  the drain began never returns. The process exits regardless, so this costs nothing but the
  request, which was not yet acknowledged.
- **The drain is bounded.** `fini()` waits `TIMEOUT_SECONDS` (10 s, `:18`) in `awaitTermination`,
  then calls `shutdownNow()`, which interrupts the jobs still running, and waits 10 s more
  (`:318-326`). A minutes-long annotation export is interrupted after 10 s, not finished.
- **On SIGTERM the inflow is still open during the drain.** `stopServer()` calls `shutdown().awaitTermination(TIMEOUT_TERMINATION_SECS)` and nothing after it
  (`GrpcServerBase.java:461`). An `ingestDataStream` never ends by itself, so after the 30 s wait
  it is still open, and its producer is still enqueuing while `finiService_()` drains. Emptying
  the queue alone (Task 5a) would then never find it empty: the workers would persist until
  `fini()` interrupts them, and the request queued or running at that moment would still be lost.

The default worker count is 7 per handler (`application.yml`). Task 5a makes the workers empty the
queue before exiting, and `stopServer()` cancels the calls still open after its wait so that the
queue the workers empty stops filling (Task 5). The bound stays, and an interrupted export is
accepted (D2).

### 8. The bucket id is deterministic, so a resent request can collide

`BucketDocument` ids are `pvName-seconds-nanos` (`BucketDocument.java:104`). A request persisted
by the drain whose acknowledgement was lost to the cancellation, and resent by the producer after
the restart, fails `insertMany` with a duplicate key. That is the visible cost of cancelling open
streams (D2), and Task 9 records what the producer sees.

## Design decisions

### D1. What the watch reacts to

One read of the marker every `SCHEMA_WATCH_INTERVAL_MILLIS` (5 s), on a daemon thread per process
started when the server becomes `READY`, with the **first read immediately** (initial delay 0).
Its result is classified by a pure function, `SchemaWatch.evaluate(MarkerState, int targetVersion)`:

| Marker | Result |
|---|---|
| present, `migrating: false`, `version == target`, no `applyingVersion` | unchanged |
| `migrating: true`, any version, failed or not | **leave**: a migration is in progress |
| `applyingVersion` present | **leave**: a migration was started and not recorded (D5) |
| `version > target` | **leave**: migrated past this build |
| `version < target` | **leave**: the marker was rewound or the database restored; the restart migrates |
| absent | **leave**: the database was replaced or the marker deleted; the restart re-probes |
| read failed | no change (D6) |

All leave conditions get the same response (D2). There is no reason to treat them differently. In
every case this process can no longer show that the schema matches its binary, and the startup
check is what decides whether it may serve again.

The immediate first read covers a claim that lands between the runner's check and `READY`, while
index creation and handler init run.

The interval is a **constant**, not configuration. A newer build's quiet period (D3) has to outlast
an older build's interval, and a newer build cannot know an older deployment's configured value.
Five seconds is one indexed read by `_id` per process. Against a sharded cluster the marker
collection is unsharded, so it is one round trip to its primary shard.

**The read is bounded on the client, not only on the server.** The watch passes the existing
`SchemaVersionMarker.read()` a database view built once at watch start:
`database.withReadPreference(ReadPreference.primary()).withTimeout(SCHEMA_WATCH_READ_TIMEOUT_MILLIS, MILLISECONDS)`
(2 s). `withTimeout` is the driver's client-side operation timeout (`timeoutMS`, driver 5.4.0):
it bounds server selection, the socket read and the server's execution together, and sends the
remaining budget as `maxTimeMS`. A server-side `maxTimeMS` alone would not cover the case that
matters most, a read stuck on a dead connection, since the driver's default socket timeout is
infinite. The API is annotated `@Alpha(Reason.CLIENT)`; that is acceptable at one call site,
because a change to it surfaces as a compile error on a driver upgrade, not as a silent change in
behavior, and Task 9.7 measures that it bounds a read against a paused server. No `read()`
overload is needed: the timeout and read preference travel on the `MongoDatabase` view.

**The read goes to the primary.** `MongoSyncClient` builds the database with `primaryPreferred`
on a replica set (`MongoSyncClient.java:87`). A secondary lagging a marker change by a few seconds,
read during an election, could show a stale claim or a lower version, and every process reading it
would leave at once: the restart storm D6 exists to prevent. With `primary()` a read during an
election fails instead, and D6 treats a failed read as no change. The risk being removed is small,
since the marker changes only during a migration, but the fix costs nothing.

*Rejected:* a server-side `maxTimeMS` alone, without the client-side timeout. It is a stable API,
but it leaves a read on a dead connection blocking the watch's only thread indefinitely, with
nothing logged; only D6's gauge would show it, and `stop()` could not wait it out (D7).

*Rejected:* a change stream on `serviceMetadata`. It needs a replica set (the primary deployment
has one, but a standalone dev database does not), adds resume-token handling, and buys a few seconds
on a path where D3 already absorbs the interval.

### D2. Leaving service is an exit, after the open calls are cancelled and the handler drains

On a leave result the watch calls `GrpcServerBase.leaveService(reason)` **on the watch thread**,
after the tick has stopped scheduling further ticks (it returns without rescheduling; nothing calls
`shutdownNow()` on the watch's own executor from inside it, which would interrupt the thread
running `leaveService()`). `leaveService()`:

1. moves `READY` → `SCHEMA_CHANGED` under the lifecycle lock (a new state, terminal like `FAILED`).
   From any other state it does nothing: a server already `STOPPING` is on its way down;
2. closes the gate (new `ReadinessGate.close()`), with a description saying why;
3. calls `health.enterTerminalState()`: every name `NOT_SERVING`, every `Watch` completed;
4. calls `server.shutdownNow()`, which cancels every open call (finding 3) and refuses new ones;
5. releases `run()`. `run()` finds `SCHEMA_CHANGED`, calls `finiService_()` (the drain), counts
   down the drain latch (below), closes the gauges, shuts telemetry down, and calls
   `exitProcess(EXIT_STATUS_SCHEMA_CHANGED)` (4).

There is no pause between steps 3 and 4, so a load balancer has no time to act on step 3; health
goes first only so that a probe arriving during the drain reads `NOT_SERVING` rather than an
unanswered port. `shutdownNow()`, not `shutdown()`, because `shutdown()` waits for open calls and
an ingestion stream never ends by itself.

The restart goes through the startup check, which, with D4, waits `NOT_SERVING` while the claim
lasts. It then serves again if the claim was released at the same version, or refuses with
status 1 once the version has passed it or a newer migration is recorded as started (D5). Under
Kubernetes the old pod is restarted in place, reports `NOT_SERVING` (liveness passes on the
`liveness` name), and is replaced once the rollout completes. That is the visible, correct end
state: this build cannot serve that schema.

**The drain runs, and what it does is stated exactly (finding 7).** With Task 5a the workers finish
their running jobs and empty the queue, so an acknowledged ingestion request is persisted rather
than lost. The drain stays bounded by `fini()`'s two 10 s waits; a job still running after the
first is interrupted. That includes an annotation export, which is accepted: it reads `buckets`
during a migration, so its output could not be trusted anyway, and holding the process open for
it extends the window in which it reads mixed-shape data. A cancelled query stream ends early
through the existing `OutboundReadinessGate` cancellation check.

**A SIGTERM during the drain must not cut it short.** `System.exit` runs the shutdown hook, and an
external SIGTERM can arrive while `run()` is still in `finiService_()`. The JVM halts when the hooks
return, so a hook that returned at once would end the drain partway, and one that shut telemetry
down would send the drain's measurements into a closed provider. So `leaveService()` creates a
`drainComplete` latch, `run()` counts it down after `finiService_()` (in a `finally`), and
`stopServer()` in `SCHEMA_CHANGED` waits on it, bounded by `TIMEOUT_TERMINATION_SECS`, before it
closes the gauges and telemetry. It does not call `finiService_()` itself. When the hook is the one
`exitProcess(4)` started, the latch is already down and the wait is immediate.

**A leave cut short by a SIGTERM exits with the SIGTERM's status, 143, not 4.** Measured on JDK 21
with a minimal program: the signal handler holds the JVM's shutdown lock while the hooks run, so
`run()`'s `System.exit(4)`, called once the latch is down, blocks, and the JVM halts with 128+15
when the hook returns. That is accepted. The latch still does its job (the drain completes, and
telemetry shuts down after it), and the process was asked to stop, which is what 143 reports.
Calling `closeGauges()` and `DpTelemetry.shutdown()` on both threads is safe: both are
synchronized and idempotent. *Rejected:* `Runtime.halt(4)` after the drain, to force the status.
It would skip the hook's telemetry shutdown on the path where no SIGTERM arrived, and one status
per cause is not worth a second exit mechanism.

**The old build is unavailable for the whole migration, and operators must be told so.** Before
this ticket, the old pods of a `RollingUpdate` across a schema change kept serving, unsafely,
until the new pod was ready, so the upgrade looked like it had no downtime. Now every old process
leaves within seconds of the claim and stays `NOT_SERVING` until it is replaced, so the service is
down for the length of the migration: hours on the customer archive. The same applies to upgrading
one service across a schema change while the others keep running: they leave at once, where before
they served until their next restart and then refused. Both are the correct outcome, since no
process can safely serve that database, but an operator will meet them as a new outage. The
runbook and the release note's behavior changes say so in those terms (Task 8).

**The shutdown bound grows past the documented grace period.** With Task 5, a SIGTERM to a
service with an ingestion stream open (the normal case, since such a stream never ends by itself)
takes up to 30 s waiting for calls (`TIMEOUT_TERMINATION_SECS`), 5 s after cancelling them
(`TIMEOUT_CANCEL_SECS`), 20 s for `fini()`'s two waits plus the last poll, and then the telemetry
flush: about 56 s. `doc/running.md` recommends `terminationGracePeriodSeconds: 60`, a margin of
about 4 s. The recommendation becomes 90 s (Task 8). A SIGTERM during a leave adds nothing to
that: the hook's wait on `drainComplete` is bounded by the same drain. *Rejected:* shortening the
30 s wait instead. It is the time a well-behaved client gets to finish a call, which has nothing
to do with ingestion streams, and a deployment setting is the cheaper thing to change.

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
`CLAIM_QUIET_PERIOD_MILLIS` (60 s) with its heartbeat running and `InitializationStatus` in
`MIGRATING`. That is twelve watch intervals. The budget for a watcher that sees the claim on its
second read is about 10 s to see it (two intervals, plus up to 2 s of read timeout),
then the cancellation, then a drain bounded at about 20 s by `fini()`'s two waits, plus the last
idle poll: a little over 30 s. A period of exactly 30 s would leave no margin for any of the terms
after the drain. Sixty seconds covers a watcher that needs several reads, for instance across a brief Mongo blip, and still costs
nothing against a migration that takes hours.

It applies only to an ordinary claim. A takeover follows at least `staleAfter` (60 s) without a
heartbeat, by which time every watcher has long since left. A fresh stamp migrates nothing. The
period is a constant because it is coupled to D1's.

**This narrows the window rather than closing it, which is why stopping every service stays the
rule.** Writes can still land during a migration from:

- a process partitioned from Mongo, paused, or otherwise slower than the quiet period to see the
  claim and drain;
- a drain that runs into `fini()`'s second wait;
- any 1.16.0 process, and any process of a build without this ticket;
- an instance nobody knew was running against the database, which is exactly the one the procedure
  exists to catch and this mechanism cannot see.

The runbook lists these (Task 8) and does not present the mechanism as an alternative to stopping.

*Rejected for this ticket: a registry of live instances that the migrator waits on.* It would give
a real ordering for builds carrying it: each process heartbeats a document, and the migrator waits
until no older build's document is live. But an entry left by a killed process would hold up every
migration until it expired, which needs the staleness logic #292 built for the claim, a second
time. That cost is out of proportion to the residual window D3 leaves, and the registry can be its
own ticket if the residual is ever shown to matter.

### D4. The startup check waits on a claim at its own version

`establishSchema()` returns "current" only when `version == target`, `migrating` is false, **and**
no `applyingVersion` is recorded (D5). A claim at `version == target` goes to `migrateOrWait()`,
which already handles it correctly except for the takeover (D5). Its first test
(`!migrating && version == target` → return) is the right completion once it also requires no
`applyingVersion`, `version > target` already refuses, and `migrationFailed` already refuses. That
last one is right here: a newer build's failed migration leaves data partway into a schema this
build does not know.

**The claim check comes before the `runSchemaMigrationsOnStartup` check.** Today
`!applyMigrations` is tested at `SchemaMigrationRunner.java:299`, after the early return; with the
early return narrowed, a claim at the target would fall through to it and throw "requires
migration to 5" against a database already at 5, and exit instead of waiting. So the order becomes:
newer version → refuse; `applyingVersion` above the target and unclaimed → refuse (D5); at the
target with a claim → `migrateOrWait()`, in **wait-only** mode if migrations are disabled and in
the ordinary mode if they are enabled; below the target → the existing `!applyMigrations`
refusal, then `migrateOrWait()`; any other combination (at the target, unclaimed, with an
`applyingVersion` at or below it, which no code path writes and only a hand edit or a partial
restore produces) → refuse as a corrupt marker, naming the fields and the runbook section, rather
than guess which way it was meant. Wait-only mode never claims and never takes over: it returns when
the claim clears at the target and throws on everything that already throws. Waiting is not
applying, so a deployment that migrates out of band gets the same protection.

**With migrations enabled, a claim at the target must stay takeable**, so wait-only mode cannot
be used here whatever the setting. Consider a holder of
this build that records its last migration and dies before releasing, the case #292's "apply
nothing and release" branch exists for. Every process of the build then starts at
`version == target` and sees the claim. Under wait-only mode, each would wait, exit 1 at the
deadline, restart, and wait again, and none would ever take the claim over. Today that claim is
harmless because `establishSchema()` returns "current" before looking at it
(`SchemaMigrationRunner.java:282`), so the narrowed check would have turned it into an outage
lasting until the manual clear. In the ordinary mode D5's filter decides: a claim with
`claimTargetVersion <= target` is taken over once stale, and the takeover returns `fromVersion ==
targetVersion`, applies nothing and releases. A newer build's claim is refused by the same filter.
With migrations disabled the same case waits for the manual clear, which is what disabling them
asks for, and the runbook says so.

A claim from a newer build that no process takes over ends this waiter at the sign-of-life deadline
(five minutes after the last heartbeat). It then exits 1, restarts, and waits again, `NOT_SERVING`
throughout with the reason in the log. A slow loop that never serves is the right outcome for a
database whose migration nobody of the newer build is completing.

### D5. The marker records each claim's target and each migration's start

Two fields with two different jobs. One says who may hold the claim and lives as long as the claim.
The other says whether the data is safe to serve and lives as long as the data's partial state.

**`claimTargetVersion`: who may hold the claim.** `claimForMigration()` and `takeOverClaim()` set
it to the claimant's `SCHEMA_VERSION`; `releaseClaim()` unsets it. `MarkerState` gains
`Integer claimTargetVersion`.

- `takeOverClaim()`'s filter admits only a claim this build may hold, in one condition so that the
  decision is atomic with the compare-and-swap (`recordApplied` does not move `heartbeatSeq`, so the
  version can change between the waiter's read and the takeover):
  `$or: [{claimTargetVersion: {$lte: target}}, {claimTargetVersion: {$exists: false}, version: {$lt: target}}]`.
  The second arm is a claim written by a #292 build without this ticket: below the target the
  previous holder's work up to this build's target is the same either way, at or above it the
  claim is finding 5's ambiguous case and is refused.
- The waiter does not attempt a takeover it can see the filter would refuse. It keeps waiting under
  D4's deadline and logs once per token that the claim belongs to a newer build. This is also what
  keeps an older build from spending the newer build's `MAX_TAKEOVERS_PER_VERSION`. **The test
  comes before the `takeoverCount >= MAX_TAKEOVERS_PER_VERSION` refusal** in `migrateOrWait()`:
  that refusal runs ahead of the takeover today, and for a claim this process would never take
  over it would throw "abandoned by 4 processes… will not be taken over again", which is wrong
  about whose claim it is and what the operator should do. A newer build's claim ends this waiter
  only at the deadline, with D4's message.
- `migrateWithClaim()`'s "apply nothing and release" branch stays. With the filter in place it is
  reached only for a same-or-older target.
- **Its "above the target" branch becomes unreachable, and stays as a refusal that does not
  release.** Today a takeover that returns `fromVersion > targetVersion` releases the claim and
  refuses to start (`SchemaMigrationRunner.java:707` Javadoc). That release is itself finding 5:
  it hands back a newer build's claim as though this process had any business with it. The filter
  admits no claim whose version can be above this build's target, so the branch can be reached
  only through a marker edited by hand between the read and the write. It becomes a refusal that
  leaves the claim as it is, stops the heartbeat, and names the state as unexpected; the claim is
  then the newer build's to resume, or the operator's to clear.

**`applyingVersion`: a migration started and not recorded.** `applyPending()` sets it to the
migration's version, through a write filtered on `heldBy(claim)` and checked on `matchedCount` like
every marker write, **before** it calls `apply()`. `recordApplied()` unsets it in the same update
that records the version. Nothing else unsets it: not `releaseClaim()`, not `markFailed()`, not a
takeover, and not the manual clear. `MarkerState` gains `Integer applyingVersion`.

- **Above this build's target, this build never serves**: the data is partway into a schema this
  build does not know. Unclaimed, it is refused at startup at once; this is what closes finding 5's
  manual clear route, and the refusal names the version and the runbook section. Claimed, it is a
  newer build's claim and goes to D4's wait like any other, which ends in the same refusal once the
  version passes the target, the claim is marked failed, or the claim is cleared. The wait keeps
  the process quiet and `NOT_SERVING` while a live newer migrator works, instead of a loop of
  exits.
- **At or below the target, it is resumed.** A claim of this build re-runs that migration from the
  recorded version, which every migration's idempotence and late-safety (#292) already permit, and
  its `recordApplied()` clears the field.
- The watch leaves on it (D1).
- A newer build that resumes sets it again for its own next migration; the field is a single
  integer because only one migration runs at a time under the claim.

The ordering matters: the field is written before the first write of a migration and removed in the
write that records the migration, so at every instant a partial migration is visible. A migration
whose holder died between `recordApplied(N)` and setting `applyingVersion = N+1` leaves the data
at exactly N, which an older build of target N may serve.

These are fields on the service marker, not a data migration, and `SCHEMA_VERSION` stays 5.
`claimTargetVersion` is unset by the manual clear in `doc/runbooks/schema-migration.md` (a leftover
value would only be overwritten by the next claim, but the documented clear should leave the
marker as a release does). `applyingVersion` is **not**, and the runbook says why.

**This ends rollback to the previous build once a migration has started, and that is a behavior
change operators must hear about.** Today, after a failed or abandoned N+1 migration and the manual
clear, build N serves again; that is finding 5, and it serves data partway into N+1. With
`applyingVersion` set, build N refuses. A migration that died during the quiet period (D3) has not
set it, so rollback from there still works, correctly, since nothing was written. From the first
`apply()` on, the supported ways forward are:

- **fix forward**: deploy N+1, or a corrected N+1, which resumes the migration and clears the field
  in its `recordApplied()`;
- **restore** the database to a backup taken at version N, then remove the field by hand;
- **remove the field by hand and roll back to N**, only when the migration's own documentation
  (D8) says the previous build may serve its partly applied state, as an additive migration like
  v5 would. A migration that says nothing, or says no, leaves fix forward and restore.

In every case every service is stopped first. The runbook gets a rollback section in these terms,
and the release note lists it under behavior changes (Task 8). *Rejected:* a per-migration flag in
code that lets the runner itself admit the previous build to a partial state. The previous build
cannot read a flag defined by a later one, so the marker would have to carry it, written by the
newer build; that is a second field whose correctness rests on the same Javadoc claim, and the
decision belongs with an operator who has read it.

**Shipping order.** #292 is merged but unreleased. If this ticket ships in the same release, every
lease-format claim in the field records its target, and the filter's second arm covers only dev
builds. 1.16.0's tokenless claims are never taken over anyway, and 1.16.0 never writes
`applyingVersion`, so a 1.16.0 migration left partway is still invisible; that is one more reason
the runbook's stop-everything rule is not optional.

### D6. A failed read changes nothing, and a gauge says how long the watch has been blind

A failed read is logged at `warn` (the first in a run of failures with its trace, then once a
minute) and otherwise ignored. It is not read as "changed": a Mongo blip would otherwise restart
every service at once, into a startup that fails while Mongo is down. It is not read as "unchanged"
indefinitely either. The new gauge `dp.schema.watch.read.age` (seconds since the last successful
read, attribute `dp.service` only) makes a blind watch visible, and `doc/metrics.md` gives the
alert.

**The case the gauge exists for is a watch that stops reading without failing.** The client-side
timeout (D1) is meant to turn a read stuck on a dead connection into a failed read, which is
logged. The gauge is the second line for whatever that does not cover: a timeout that does not
behave as measured on some topology, a scheduler thread that has stopped, anything that keeps
ticks from completing without throwing. The gauge grows without bound in that state, and nothing
else would show it. A read that fails while data
reads succeed is less likely than it first appears: a role missing `find` on `serviceMetadata`
already fails startup, which reads the same marker. During an outage the data path fails too, so
requests are already erroring.

*Rejected:* exiting after N failed reads or a fixed time. It turns a database outage into a restart
storm across every service, and buys nothing the gauge does not.

### D7. The watch is started by `GrpcServerBase`, from a database the runner registered

`GrpcServerBase` knows nothing about Mongo, and the clients are built inside three handlers'
`init_()` (the reason #293 D1 gave for not splitting them). So the runner records the database it
just verified in a static holder, `SchemaWatch.verifiedDatabase()`, at the end of a successful
`run()`. `GrpcServerBase` clears the holder before `initService_()` and reads it once the server is
`READY`. If it is non-null, the watch starts with that database and `SCHEMA_VERSION`. If it is null,
there is no watch (`IngestionStreamGrpcServer`).

Each process runs the runner twice, through two Mongo clients (premises above), so the holder is
written twice. **The last registration wins**, and that is sound because both name the same
database through clients with the same configuration; the watch reads through whichever client
registered last, and both are open until `finiService_()`.

The static is justified as `InitializationStatus` is (#293 D7): it describes the database, not a
server. Clearing it before `initService_()` stops a server picking up a registration left by an
earlier one in the same JVM.

**The integration tests never start a watch, and that is required, not incidental.**
`GrpcIntegrationServiceWrapperBase` does not call `start()`, and `MongoTestClient.init()` empties
`dp-test` between tests. A watch running there would see the marker vanish and exit the test JVM.
The runner still registers its database in the ITs; nothing reads it. `GrpcServerBaseStartupTest`
drives the watch through an injectable source (Task 7).

The watch is stopped first in `stopServer()`, before `finiService_()` closes the client whose
database it reads. In `leaveService()` it has already stopped itself (D2).

**The watch's start and stop are ordered by the lifecycle lock.** Started
outside the lock, a `stopServer()` that ran between `becomeReady()` and the start would find no
watch to stop, and the watch would then read through a client `finiService_()` is closing. A
leave result from it would do nothing (`leaveService()` acts only from `READY`), but the reads
would log spurious failures. So the init thread starts the watch and publishes it to a field under
the lifecycle lock, only if the state is still `READY`; `stopServer()` takes the field and nulls
it under the same lock, in the block where it moves to `STOPPING`, and stops it after releasing
the lock.

**`stop()` never interrupts, and waits briefly for a read in progress.** It is reachable from the
hook thread while the watch thread is inside `leaveService()` (a SIGTERM arriving just after a
leave result), so it uses the executor's `shutdown()`, not `shutdownNow()`, and does nothing once
the watcher has marked itself stopped. It then waits up to `SCHEMA_WATCH_STOP_WAIT_MILLIS`
(3 s: the read's 2 s client-side timeout plus a margin) for a tick in progress to finish, so that
`finiService_()` does not close the client under it. The client-side timeout (D1) is what makes
that wait sufficient: a read on a dead connection fails within it. Should a tick outlast it
anyway, the stop goes on regardless; the thread is a daemon.

### D8. A new migration must say what a write from the previous build does during it

D3 leaves a window, so a write from the previous build can land while a migration runs: from a
process slower than the quiet period, from a 1.16.0 process, or from the drain. The #292 rule
already requires each migration to be safe beside a displaced holder of its own build. This adds a
requirement to its Javadoc: say what a previous-build write landing mid-migration does, and either
tolerate it (filter on the state read, or make the write monotone, as v2/v3 now do) or name it as
the reason the release note must insist on stopping services first.

It must also say **whether the previous build may serve the migration's partly applied state**,
which is what an operator reads before removing `applyingVersion` by hand to roll back (D5). An
additive migration (a new collection seeded, a field added that the previous build ignores) can
say yes; one that rewrites or removes what the previous build reads says no. The release note
that ships the migration repeats the answer, since that is where an operator in the middle of a
failed upgrade will look. Both requirements go in CLAUDE.md beside the idempotence rule (Task 8).

## Implementation tasks

### Task 1. `ReadinessGate`

Add `close()` (sets the volatile false). Update the class Javadoc: the gate opens once and closes at
most once, on leaving service. No other change; the description supplier is already read per call.

### Task 2. `InitializationStatus`

Add phase `SCHEMA_CHANGED`, set by `leaveService()`, so that `describe()` gives the gate's reason
("service is leaving: the database schema is being migrated or has changed; see the log"). The
reason must not name the holder (a pid and host, as #293 decided). Keep `setStarting()`,
`setMigrating()` and `setWaiting()` from overwriting it: once set it is terminal for the process.
Because the class is static, a terminal phase would leak between tests in one JVM:
`resetForTest()` must clear it, and every test that drives `leaveService()` calls it in `tearDown`.

### Task 3. `SchemaWatch` (new, `common/mongo/migration`)

- `evaluate(MarkerState, int target)`: the pure classification of D1, returning a result with a
  human-readable reason.
- The static holder `register(MongoDatabase)` / `verifiedDatabase()` / `clear()` (D7), last
  registration wins.
- A watcher: a single-thread `ScheduledExecutorService` with a daemon thread
  `dp-schema-watch-<service>`, first tick immediately, then every `SCHEMA_WATCH_INTERVAL_MILLIS`.
  The read goes through `SchemaVersionMarker.read()` on a view built once at watch start,
  `database.withReadPreference(ReadPreference.primary()).withTimeout(SCHEMA_WATCH_READ_TIMEOUT_MILLIS, MILLISECONDS)`
  (D1). The test seam's `Supplier<MarkerState>` replaces the read, not the view, so a unit test
  asserts the view's read preference and timeout separately. Each tick is under
  `catch (Throwable)`; a fatal one (`QueueHandlerBase.isFatal`) halts with status 3, as everywhere
  else. On the first leave result the tick marks the watcher stopped, so no further tick runs, and
  calls the `Consumer<String>` on its own thread. `stop()` is for callers on other threads
  (`stopServer()`): a no-op when called from the watch thread or once the watcher has stopped
  itself, otherwise the executor's `shutdown()` (never `shutdownNow()`) followed by a wait of up
  to `SCHEMA_WATCH_STOP_WAIT_MILLIS` for a tick in progress (D7). It tracks the last
  successful read for the gauge, and logs failures per D6.
- A test seam taking the interval and a `Supplier<MarkerState>` in place of the database.

### Task 4. `SchemaVersionMarker` and `SchemaMigrationRunner`

- Marker: `FIELD_CLAIM_TARGET_VERSION` and `FIELD_APPLYING_VERSION`, both read into `MarkerState`.
  - `claimForMigration()` and `takeOverClaim()` take the target and set `claimTargetVersion`;
    `takeOverClaim()`'s filter gains D5's `$or`; `releaseClaim()` unsets `claimTargetVersion` and
    leaves `applyingVersion`.
  - New `markApplying(database, claim, version)`: filtered on `heldBy(claim)`, `matchedCount`
    checked through `claimWriteMatchedNothing()` like the other holder writes.
  - `recordApplied()` unsets `applyingVersion` in its existing update.
  - `markFailed()` leaves `applyingVersion`.
- Runner:
  - `establishSchema()` in D4's order: newer version → refuse; unclaimed `applyingVersion > target`
    → refuse; at the target and `!migrating` and no `applyingVersion` → current; at the target with
    a claim → `migrateOrWait(waitOnly = !applyMigrations)`; below the target → `!applyMigrations`
    refusal, then `migrateOrWait(false)`; anything else → the corrupt-marker refusal (D4). A
    claimed `applyingVersion > target` goes to the wait like any foreign claim, and ends in the
    refusal once the version passes the target or the claim is cleared (D5).
  - `migrateOrWait()`: the completion test also requires no `applyingVersion`; an unclaimed marker
    with `applyingVersion > target` throws D5's refusal; wait-only mode skips both the claim and the
    takeover; the takeover is skipped when D5's filter would refuse it, logged once per token, and
    that test runs before the `takeoverCount` refusal (D5).
  - `migrateWithClaim()`: the "above the target" branch no longer releases the claim; it stops
    the heartbeat and refuses with the claim left in place (D5).
  - `applyPending()`: `markApplying()` before each `apply()`.
  - After an ordinary claim, wait `CLAIM_QUIET_PERIOD_MILLIS` before `applyPending()`: interruptible,
    inside the heartbeat's `try`.
  - **The quiet period is a constructor parameter, and both test-seam constructors default it to 0.**
    Only the production constructor uses `CLAIM_QUIET_PERIOD_MILLIS`. Eight test sites construct the
    runner, among them `SchemaMigrationRunnerTest`'s end-to-end runs from a legacy database and the
    `V*` migration tests, and each claim there would otherwise cost 60 s. The quiet-period test
    passes a short positive value explicitly.
  - At the end of a successful `run()`, call `SchemaWatch.register(database)`.
- Update the class Javadoc and `migrateWithClaim()`'s on the "apply nothing and release" branch
  and on the "above the target" branch.
- `Migration`'s Javadoc: the two D8 requirements beside the idempotence and late-safety rules.
  v1–v5 are not annotated: their previous build is 1.16.0 or earlier, which never reads
  `applyingVersion`, so the answer would guide no decision.

### Task 5. `GrpcServerBase`

- Add `Lifecycle.SCHEMA_CHANGED` and `EXIT_STATUS_SCHEMA_CHANGED = 4`. Document the transitions in
  the class comment: `READY` → `SCHEMA_CHANGED` by the watch, terminal, and never overwritten by
  `stopServer()`, `blockUntilShutdown()` or the shutdown hook.
- Clear `SchemaWatch` before `initService_()`. Start the watch in `initialize()`'s `if (ready)`
  block, beside the "service ready" log and under its own `catch (Throwable)` — **not** in
  `becomeReady()`, which runs inside the `try` that treats a throw as a failed initialization. A
  watch that fails to start is logged and the server serves unwatched, which is the behavior before
  this ticket. The start and the publication of the watch field happen under the lifecycle lock,
  only while the state is `READY` (D7).
- `stopServer()`: when `awaitTermination(TIMEOUT_TERMINATION_SECS)` returns false, call
  `shutdownNow()` and wait a short bounded time more (`TIMEOUT_CANCEL_SECS`, 5 s), so that calls
  still open — an ingestion stream never ends by itself — are cancelled before `finiService_()`
  drains (finding 7). Without it Task 5a's drain never finds the queue empty while a producer
  streams. Log the cancellation at `warn` with the count of open calls if available, otherwise
  without it.
- `leaveService(reason)`: D2's steps 1–4, creating the `drainComplete` latch under the lifecycle
  lock with the transition, with the log call at `error` under its own `catch (Throwable)` and the
  shutdown in a `finally`, the same shape as `failInitialization()`.
- `run()`: in `SCHEMA_CHANGED`, `finiService_()`, then `drainComplete.countDown()` in a `finally`,
  then the existing close/shutdown/exit sequence with status 4. `blockUntilShutdown()` must not
  call `finiService_()` for `SCHEMA_CHANGED`, since `run()` does.
- `stopServer()` in `SCHEMA_CHANGED`: leaves the state alone, does not call `finiService_()`, and
  waits on `drainComplete` (bounded by `TIMEOUT_TERMINATION_SECS`) before closing the gauges and
  telemetry (D2).
- Stop the watch first in `stopServer()`: take and null the field under the lifecycle lock, call
  `stop()` after releasing it (D7).
- An overridable `schemaWatchSource()` seam for the test (D7).

### Task 5a. `QueueHandlerBase`: the workers empty the queue before they exit

Finding 7. Once `shutdownRequested` is set, a worker exits only when a poll returns no job, instead
of before polling. The loop condition becomes "not interrupted, and (not shutting down, or the last
poll returned a job)". A queued job is therefore run by whichever worker takes it, and a gRPC
thread blocked in `requestQueue.put()` gets its slot and its job is run as well, while any worker
is still polling. The teardown bound is unchanged: an idle worker's poll returns null after
`POLL_TIMEOUT_MILLIS`, as before, so CLAUDE.md's "the worker poll timeout bounds teardown" still
holds. `fini()`'s two 10 s waits stay the outer bound. No second `requestQueue.put` site and no
sentinel job, per CLAUDE.md.

The drain empties the queue only once nothing is filling it. On the leave path `leaveService()`'s
`shutdownNow()` has already cancelled every call; on the SIGTERM path that is Task 5's
`shutdownNow()` after the termination wait. Together they fix the pre-existing loss of one
acknowledged ingestion request per handler on shutdown, and the release note says so, with the
residual: a request whose job is still running when `fini()` interrupts at 10 s can still be
lost, as can one in flight on a gRPC thread when its call is cancelled.

### Task 6. `DpMetrics`

Add `dp.schema.watch.read.age` (unit `s`, attribute `dp.service`), registered with the other
gauges in `registerGauges()`. It reports nothing while no watch is running.

### Task 7. Tests

Each regression test is first run against the unfixed code and must fail there (the repo's
practice).

- **`SchemaWatchTest`** (unit): every row of D1's table, including `migrating` with
  `migrationFailed`, `applyingVersion` with `migrating: false`, and the read-failure path; the
  first read happens immediately; the watcher stops after the first leave and runs no further
  tick; `stop()` from the watch thread does not interrupt it; a throw inside a tick does not end the
  watcher; a read that blocks lets the read age grow; the database view the watcher reads through
  has read preference `primary` and a timeout of `SCHEMA_WATCH_READ_TIMEOUT_MILLIS` (D1).
- **`SchemaMigrationLeaseTest`**, against `dp-test`:
  - startup at `version == target` with a live claim waits, then serves when the claim is released
    at that version, and refuses when the version advances (finding 2);
  - the same with `runSchemaMigrationsOnStartup` false: it waits, rather than throwing "requires
    migration" (D4);
  - **the dead same-build holder at the target (D4):** a stale claim at
    `version == target` with `claimTargetVersion == target` and no `applyingVersion` is taken over
    and released by a starting process with migrations enabled, which then serves; with migrations
    disabled the same marker is waited on and never taken over. To show the first case guards
    something, run it with wait-only mode forced on for a moment and see it fail at the deadline;
  - a newer build's stale claim whose `takeoverCount` is at `MAX_TAKEOVERS_PER_VERSION` ends the
    older waiter with D4's deadline message, not the "abandoned by 4 processes" refusal (D5);
  - a takeover that returns a version above the target (the marker edited between the read and
    the write, through a test hook) refuses and leaves the claim held, token unchanged (D5);
  - a marker at the target, unclaimed, with `applyingVersion <= target` is refused as corrupt (D4);
  - **finding 5's regression:** an older waiter does not take over a stale claim whose
    `claimTargetVersion` is above its target, and does not release it. Also the absent-field case
    at `version == target`, and a version that reaches the target between the read and the
    takeover (the filter refuses it);
  - **finding 5's manual-clear route:** a marker at `version == target`, unclaimed, with
    `applyingVersion > target` is refused at startup;
  - `applyingVersion` is set before a migration's first operation, cleared by its `recordApplied`,
    survives a release, a failure mark and a takeover, and a same-build claim with
    `applyingVersion <= target` resumes and clears it;
  - `claimTargetVersion` is written on claim and takeover and unset on release;
  - no migration operation runs before the quiet period has passed (a short positive value through
    the seam), and the seam constructors default it to 0.
- **`GrpcServerBaseStartupTest`**, through the real `start()` and a fake watch source:
  - on a leave result, health is `NOT_SERVING` on all three names, an open server-streaming call is
    cancelled, `finiService_()` runs once and before `exitProcess(4)`, and a new call is refused;
  - an open health `Watch` does not hold the exit (the #293 PR #333 case, again);
  - the shutdown hook run by the exit does not overwrite `SCHEMA_CHANGED` or drain twice;
  - a `stopServer()` called while `run()` is inside a slow `finiService_()` waits for it to finish
    before shutting telemetry down (the exit status in that case is the hook's, not 4; the test
    overrides `exitProcess()`, so it asserts the order, and Task 9.4 measures the status);
  - a leave result after `stopServer()` has begun does nothing;
  - a `stopServer()` that wins the race with the watch start leaves no watch running (D7), and a
    `stop()` called while the watch thread is inside `leaveService()` does not interrupt it;
  - `stopServer()` cancels a server-streaming call still open after its termination wait, before
    `finiService_()` runs (a shortened wait through the test seam);
  - a server with no registered database starts no watch.
- **`QueueHandlerBaseLifecycleTest`** (Task 5a): a job queued when `fini()` is called is run; a
  thread blocked in `enqueueJob` when `fini()` is called returns and its job is run; idle teardown
  is still bounded by the poll timeout; a producer that keeps enqueuing during `fini()` holds the
  drain only until `fini()`'s first wait, then is interrupted (the bound is unchanged).
- **`SchemaMigrationRunnerTest`**: the registration happens on every successful path (fresh stamp,
  current, migrated, waited) and on no failing one.

### Task 8. Documentation

- `doc/runbooks/schema-migration.md`:
  - **Lead with the rule, unconditionally: stop every service of every build before an upgrade
    that changes the schema, and start only the new build.** State that this holds whatever the
    services do on their own, and that the mechanism below is a safety net for when the rule was
    not followed, not a way to upgrade without stopping. Give the reasons in the operator's terms:
    the residual windows of D3, 1.16.0 and other pre-#331 processes, and instances nobody knew
    about.
  - What running services of this build do when they see a migration: leave service, exit 4,
    restart into a wait. The quiet period.
  - `claimTargetVersion` in the manual clear; `applyingVersion` not cleared by it, why, and the
    cases for removing it by hand, with every service stopped first.
  - **A rollback section** (D5): once a migration's first `apply()` has run, the previous build
    refuses to start; the ways forward are fix forward, restore and then remove the field, or
    remove the field and roll back only where the migration's documentation says the previous
    build may serve its partial state (D8). A migration that died in the quiet period wrote
    nothing and leaves no field, so rolling back from there needs only the manual clear.
  - **Availability** (D2): with this build running, a rolling update across a schema change takes
    the old build out of service at the claim, for the whole migration, and so does upgrading one
    service while the others run. State it as the expected outcome, not a fault.
  - With `runSchemaMigrationsOnStartup` disabled, a claim left at the current version by a holder
    that died is waited on, not taken over, and needs the manual clear (D4).
  - The manual clear itself gains a first step: stop every service before clearing, since a
    waiting older build serves the moment the claim reads clear.
- `doc/running.md`: exit statuses 1, 3 and 4, and what a supervisor should make of a restart loop
  on 1 after a 4; that a leave interrupted by a stop exits with the stop's status (143 on
  SIGTERM), not 4 (D2); that a stop now cancels calls still open after its 30 s wait; and the
  `terminationGracePeriodSeconds` recommendation raised from 60 to 90 s, with the arithmetic
  (30 s for calls, 5 s after cancelling, about 20 s of handler drain, the telemetry flush) so that
  an operator changing any term can redo it (D2).
- `doc/metrics.md`: the new gauge, an alert on it, and the hung-connection case it exists for.
- `doc/release-notes/NEXT.md`: a section for #331, repeating the stop-everything rule. If it ships
  beside #292, it is also the fix to #292's takeover (finding 5), stated as such rather than as a
  change in behavior. Task 5a's and Task 5's fix to the shutdown drain, as a fix, with its
  residual (Task 5a), and the cancellation of calls still open after the termination wait as a
  change in shutdown behavior. Under behavior changes, separately from the fixes: the old build
  leaves service for the whole migration during a rolling update or a one-service upgrade (D2);
  the previous build can no longer be rolled back to once a migration has started, with the ways
  forward (D5); and the grace period recommendation raised to 90 s.
- `CLAUDE.md`: a section of invariants (the watch's triggers and immediate first read, exit not
  gate, the drain latch, the constants coupled across builds, the ITs never start a watch, the
  claim's target and the takeover filter, `applyingVersion`'s lifetime and that nothing but
  `recordApplied` clears it, wait-only mode only when migrations are disabled and why, the
  watch's start and stop under the lifecycle lock and a `stop()` that never interrupts, the
  workers empty the queue before exiting and `stopServer()` cancels what is still open so that
  they can, that `System.exit` during a SIGTERM's hooks blocks and the SIGTERM's status
  wins, the watch's read on `primary()` with a client-side timeout and why, and that no process
  releases a claim aimed past its own target), and D8's two requirements beside
  "Every migration must be idempotent". Correct #293's statement that the gate "opens once".

### Task 9. Measure before merge

Following the repo's practice of checking behavior against a real system before relying on it,
with the shaded jar and a throwaway `mongo:8.0`:

1. An ingestion service serving an open `ingestDataStream`. Set `migrating: true` on the marker
   with `mongosh`. Record what the producer receives and when, which requests are persisted after
   the cancel and whether each of those had been acknowledged, whether any gRPC thread is left in
   `enqueueJob`, the exit status, and that the restart waits `NOT_SERVING`, then serves when the
   claim is cleared.
2. In the same run, resend from the producer, after the restart, the requests whose
   acknowledgements it did not receive, and record what it gets back for the ones the drain
   persisted (finding 8: a duplicate-key error is expected).
3. The same with a long `querySamplesStream` and with an export in progress, recording the drain
   time and what the export's caller receives when the export is interrupted.
4. A SIGTERM sent during the drain of (3): the drain completes, telemetry shuts down after it,
   and the exit status is 143, not 4 (D2; measured on JDK 21 with a minimal program, to be
   confirmed on the service).
5. A SIGTERM to a service with an open `ingestDataStream` whose producer keeps sending: the
   stream is cancelled after the 30 s termination wait, the queued request is persisted, and
   the drain finishes within `fini()`'s bound (Task 5).
6. A newer-target claim left stale, with an older build waiting: it must not take over (finding
   5), checked on the real marker rather than only in the unit test. Then the manual clear with
   `applyingVersion` left above the older build's target: the older build refuses.
7. The watch's read against a server that stops answering (`docker pause` on the Mongo container,
   so connections stay open and silent): each tick fails within about 2 s and is logged, the
   service does not leave, the read-age gauge grows, and a `SIGTERM` in that state finishes
   without waiting on the watch past `SCHEMA_WATCH_STOP_WAIT_MILLIS` (D1, D6, D7). If the
   client-side timeout does not bound the read, record it as a departure: D7's stop wait then
   falls back to "the stop goes on regardless", and D6's gauge becomes the only signal again.
8. The full SIGTERM time of (5), from the signal to the process exit, against the 90 s grace
   period recommendation (D2).

If (1) shows that a cancelled stream's requests already in flight on the gRPC thread can still be
enqueued after the drain has finished, D2 also needs a handler-side refusal. Record it as a
departure.

## Implementation notes

Departures from the plan as merged, made during implementation. None changes a decision.

- **Seam names.** Task 5's `schemaWatchSource()` is `GrpcServerBase.startSchemaWatch(Consumer<String>)`,
  which returns the started watch (or null); the test overrides it. Task 3's `Supplier<MarkerState>`
  is `SchemaWatch.MarkerSource`, a functional interface whose `read()` throws `DpException`, so the
  production source is `SchemaVersionMarker.read()` on the watch view unchanged.
- **Three more test seams** the plan's tests needed: `GrpcServerBase.terminationTimeoutMillis()`
  (the "shortened wait through the test seam" of Task 7), `GrpcServerBase.beforeSchemaWatchStart()`
  (a no-op hook between `READY` and the watch start, so the test can make a stop win that race),
  and `SchemaMigrationRunner.applyMigrationsOnStartup()` (the configuration is read once per JVM,
  so the wait-only tests could not otherwise disable migrations).
- **Marker signatures.** `claimForMigration()` and `takeOverClaim()` take the target as a parameter
  after the observed version / sequence. The filter's condition is `SchemaVersionMarker.mayBeHeldBy()`,
  with an overload over a read `MarkerState` that the waiter uses for its own test (D5).
- **`migrateOrWait()` also refuses inside the loop** the two unclaimed states D4 refuses at entry
  (`applyingVersion` above the target; at the target with `applyingVersion` at or below it), since
  a release can produce them while a process waits. In wait-only mode an unclaimed marker below the
  target, which only a rewind produces, gets the `runSchemaMigrationsOnStartup` refusal.
- **The quiet period is skipped when there is nothing to apply**, and sets `InitializationStatus`
  to `MIGRATING` at the first pending version.
- **D7's premise that `finiService_()` closes the client is not so**: `MongoClientBase.fini()`
  closes nothing. Stopping the watch first is kept; it costs nothing and does not depend on that.
- **`stop()` from the watch thread** marks the watch stopped and returns, rather than doing nothing,
  so that a tick in progress does not reschedule.

## Task 9 results

Measured 2026-11-30 with the shaded jar built from this branch, JDK 21, against a throwaway
`mongo:8.0` (standalone), with an ingestion service and a producer sending one single-sample
request every 100 ms over `ingestDataBidiStream` (scenarios 3 and 4 used the query and annotation
services; their setup is given there).

1. **Leave on a claim.** A newer-build claim (`claimTargetVersion: 6`) written with `mongosh` 4 s
   into the stream. The watch saw it 2.9 s later (one interval); the producer's stream ended
   `CANCELLED` (`RST_STREAM ... CANCEL`) at the same moment; the process exited **4** 1.06 s after
   the claim was seen. 64 requests sent, 64 acknowledged, **all 64 persisted**; none lost, and the
   process exited, so no thread was left in `enqueueJob`. The restart waited `NOT_SERVING`
   (`liveness` `SERVING`), logged that it would not take the newer build's claim over, and served
   within a second of the claim being released at version 5.
2. **Resend after the restart.** Resending four requests the drain had persisted: each got an
   ordinary **`ACK`** (ingestion acknowledges on enqueue), and the duplicate key (`E11000` on
   `buckets._id`) appears only in the service log and the request status. A producer does not see
   it on the stream. Finding 8 holds; the out-of-scope item stands.
3. **A slow `querySamplesStream` and an HDF5 export, then a claim.** Query and annotation
   services over 30,000 buckets (100 PVs, 300 s at 1 kHz). The stream's reader took one ~3 MB
   message a second; the export, a 300 s dataset of all 100 PVs, takes 19.7 s uninterrupted. A
   claim written 4 s in was seen 1.6 s later by both services.
   - **Query**: the stream's dispatcher was parked on the outbound gate; the cancel freed it at
     once (`dp.outcome` `abandoned`, logged as a slow query). The client got one message already
     buffered, then `CANCELLED`, 2.0 s after the leave. **The drain took 0.11 s**; exit **4**.
   - **Annotation**: the export's caller got **`CANCELLED` within 3 ms of the leave** and no file
     path. The job is not cancellable and ran on: `fini()`'s first 10 s wait timed out, the
     interrupt ended it as a `MongoInterruptedException` on its next `getMore`, and its error
     response, sent to a server already terminated, threw `RejectedExecutionException`, which the
     worker caught and logged as a dropped job. **The drain took 10.75 s**; exit **4**.
   - **The interrupted export leaves a truncated `.h5` file** at its final path (479 MB of
     571 MB). Pre-existing: any stop that interrupts an export does the same, and so does (4).
     Not a #331 change; it belongs to the export path.
4. **A `SIGTERM` during the annotation's drain of (3).** Two findings, one fixed here.
   - **The HDF5 library fails an export at the signal.** With the `SIGTERM` 3 s into the drain
     the job failed at once with `H5G_loc(): invalid file ID`: the native library's open file was
     invalidated as shutdown began (mechanism not identified; nothing in the jar registers a Java
     hook). The drain then finished, the hook went on, and the exit was **143** 0.6 s after the
     signal. Measured on macOS only.
   - To hold the drain longer than the signal, the Mongo container was paused right after the
     leave, so the job sat in a socket read. The `SIGTERM` came 3 s later; the hook waited on the
     drain latch until `fini()`'s two 10 s waits ran out, and the process exited **143**,
     **17.3 s after the signal**. The hook waited for the drain, as D2 requires.
   - **Telemetry did not shut down after the drain: departure, fixed.** The Prometheus endpoint
     stopped answering **0.17 s after the signal**, with the drain running 17 s more. The cause is
     the OpenTelemetry SDK's own JVM shutdown hook, which `DpTelemetry` left enabled since #212 as
     "harmless alongside" `stopServer()`; the JVM runs every hook at once, so it closed the
     provider at the signal, on every `SIGTERM`, not only a leave. `DpTelemetry.init()` now calls
     `disableShutdownHook()`, and `DpTelemetryPrometheusTest.testTelemetryIsShutDownOnlyByTheServerStop`
     (a child JVM scraping from a hook) failed before the change and passes after. Re-measured
     with the fix: the endpoint answered until 0.4 s before the exit, after the drain.
5. **`SIGTERM` with a producer still streaming.** Exit **143** after **30.6 s**: the stream ended
   `CANCELLED` at 30.0 s, after the termination wait. 316 sent, 316 acknowledged, **all 316
   persisted**; before #331 the one queued request was lost on every stop. One departure in what an
   operator sees: the "calls still open ... cancelling them" `warn` and the handler's "fini
   completed" lines are **not in the log**, because Log4j's own shutdown hook stops logging when a
   `SIGTERM` arrives. Only the hook's `System.err` lines survive. The behavior is as designed; the
   log line cannot be relied on.
6. **A stale newer-build claim, then the manual clear.** A claim with `claimTargetVersion: 6`,
   `applyingVersion: 6` and a heartbeat that never moved. After 80 s (past the 60 s staleness) the
   service of target 5 had not taken it over (`takeoverCount` 0, token unchanged) and had logged
   that the claim targets version 6. After the manual clear, which leaves `applyingVersion`, it
   refused at once with "schema migration version 6, newer than this service supports (5), was
   started on this database and not completed" and exited **1**.
7. **A paused server.** `docker pause` on the container: each watch read failed with the driver's
   client-side "Operation exceeded the timeout limit"; one `warn` with its trace, the service did
   not leave, and `dp_schema_watch_read_age_seconds` went from 0.05 to 20.1 over 20 s. A `SIGTERM`
   while paused exited 143 in **1.6 s**: the stop did not wait on the watch past its bound.
8. The full `SIGTERM` time of (5) was 30.6 s with the drain finding an empty queue, inside the 90 s
   recommendation; the 56 s figure is the bound when `fini()`'s waits are used in full.

No departure changes D2: no request was enqueued after the drain finished. The one departure,
(4)'s telemetry order, was a pre-existing defect in `DpTelemetry`, fixed in this PR.

## Out of scope

- A standalone migration entry point (Kubernetes Job or Helm hook), as in #293's out-of-scope list.
- The instance registry of D3's rejected alternative; ticket it if the residual window is ever
  shown to matter.
- Protecting 1.16.0 or earlier processes: they cannot be changed (finding 4).
- Making a duplicate-key `insertMany` on a resent ingestion request succeed as a no-op (finding 8);
  a change to ingestion's idempotence, and its own ticket if Task 9 shows it matters to producers.
- `IngestionStreamGrpcServer` reacting when the ingestion service it subscribes to leaves: its
  subscriptions end with an error, as on any ingestion restart.
- The async client (`MongoAsyncClient`), which skips the version check altogether and is off every
  production path (CLAUDE.md, The async client skips the version check).
- Making existing migrations v1–v5 tolerate previous-build writes: they ran in a release where the
  procedure was the only control, and D8 applies from v6 on.

## Dependencies and sequencing

- **#293 (merged)** supplies the health service, the gate and the lifecycle this extends.
- **#292 (merged, unreleased)** contains finding 5. Ship this ticket in the same release as #292 if
  possible: every lease-format claim in the field then records its target, and every lease-format
  migration its start (D5). If it misses that release, the filter's absent-field arm covers the
  claims written in between; migrations started by those builds are not recorded.
- **Protection begins one upgrade after the release carrying this ticket.** The watch must be in
  the build being upgraded from, and the quiet period, claim target and applying record in the
  build being upgraded to. A v6 migration (#198 or other) released *together with* this ticket is
  not protected on that upgrade; the release note must say so, and say that stopping every service
  is required for it.
- No dp-grpc change. No schema migration; `SCHEMA_VERSION` stays 5. No new configuration keys: the
  interval, read timeout, stop wait and quiet period are constants (D1, D3, D7), as is the
  cancel wait after `stopServer()`'s termination wait (Task 5).
- Task 4 and Task 5 depend on Task 3. Task 1, Task 2, Task 5a and Task 6 are independent, though
  Task 5a fixes the SIGTERM drain only together with Task 5's cancellation of open calls. Task 9
  must be done before merge and can change D2.
