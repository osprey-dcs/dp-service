# Schema migration

The services apply pending database schema migrations at startup, and **refuse to start** on a schema
they cannot handle. This document covers what an operator needs to know: how to read the current
version, what each startup failure means, and how to recover from an interrupted migration.

Implemented under [issue #254](https://github.com/osprey-dcs/dp-service/issues/254); the takeover of
a migration whose process has gone away under
[issue #292](https://github.com/osprey-dcs/dp-service/issues/292); running services leaving when a
migration starts under [issue #331](https://github.com/osprey-dcs/dp-service/issues/331). To rehearse
the migrations against a copy of a production database before upgrading it, see
[schema-migration-rehearsal.md](schema-migration-rehearsal.md).

---

## The rule: stop every service before an upgrade that changes the schema

**Stop every service, of every build, before upgrading to a release that changes the schema, and
start only the new build.** This holds whatever the services do on their own. A release note says
when a release changes the schema; the steps are under
[Upgrading to a release that changes the schema](#upgrading-to-a-release-that-changes-the-schema).

From the release that carries #331, a service that is serving when another process starts a
migration notices within a few seconds and leaves service (see
[What a running service does when a migration starts](#what-a-running-service-does-when-a-migration-starts)).
That is a safety net for when the rule was not followed. It is not a way to upgrade without
stopping, because it leaves windows in which a write from a previous build can still land during a
migration:

- a process partitioned from MongoDB, paused, or otherwise slower than the migration's one-minute
  quiet period to see the claim and drain;
- a drain that runs past its first ten seconds (a request still being handled then is interrupted);
- every 1.16.0 process, and every process of a build released before #331: they do not watch;
- an instance nobody knew was running against the database. This is the one the rule exists to
  catch, and the safety net cannot see it.

---

## Why the service stops instead of continuing

Most of this repo's serious defects share one shape: a **wrong answer rather than an error** (see the
max bucket span invariant, the `querySamples` fragment clamp, and the blank-criterion guard). A
skipped migration is another instance. The first migration renames the annotation `comment` field to
`description`; an annotation that has not been migrated reads back with a *null description* — no
error, and indistinguishable from a record legitimately saved without one.

A delivery mechanism that also failed silently would compound one silent failure with another. So the
service fails closed: if it cannot establish that the database is at the schema version it expects, it
stops rather than serving requests against data it may misread.

The practical consequence is that a bad migration becomes an **outage**, which is visible, rather than
**silent corruption**, which is not. That trade is deliberate.

---

## Reading the current state

```js
db.serviceMetadata.findOne({_id: "schemaVersion"})
```

```js
{
  _id: "schemaVersion",
  version: 1,                  // schema version the database is at
  updatedAt: ISODate("..."),
  migrating: false,            // true while a migration is in progress
  appliedMigrations: [
    { version: 1, description: "rename annotation 'comment' field to ...", appliedAt: ISODate("...") }
  ]
}
```

While a migration is running the document also carries the claim of the process running it:

```js
{
  migrating: true,
  migratingSince: ISODate("..."),      // when this process claimed, or took over, the migration
  migratingHost: "12345@dp-ingest-0",  // the JVM's runtime name, typically pid@hostname
  claimToken: "6f1c...",               // identifies this claim; changes on every takeover
  heartbeatSeq: Long("42"),            // incremented every 10 s while the process is alive
  migratingHeartbeat: ISODate("..."),  // server time of the last heartbeat
  takeoverCount: 0,                    // takeovers since the version last advanced
  claimTargetVersion: 6                // the schema version the holder migrates to
}
```

`migratingHeartbeat` is the field to read: a value within the last few seconds means the migrating
process is alive. A claim with **no** `claimToken` was written by 1.16.0 or earlier, which has no
heartbeat. A claim with no `claimTargetVersion` was written by a build released before #331.

While a migration is being applied the marker also carries the version being applied:

```js
{
  applyingVersion: 6                   // migration 6 was started and has not been recorded
}
```

`applyingVersion` is written before a migration's first change to the data and removed by the same
write that records the migration's version. **Nothing else removes it**: not a release of the
claim, not a failure, not a takeover, and not the manual clear. So a migration left partway is
visible on the marker until a process completes it. A service whose schema version is below
`applyingVersion` will not serve the database; see [Rolling back](#rolling-back).

A migration that **failed** leaves its claim in place with three more fields, and stays that way
until an operator clears it:

```js
{
  migrationFailed: true,
  migrationFailedVersion: 4,
  migrationFailedMessage: "error stamping column discriminators: ..."
}
```

The version is a **plain incrementing integer owned by the service code**, not the Maven project
version. Most releases change no schema, so the two move at different rates.

---

## What happens at startup

| Marker | Database | Action |
|---|---|---|
| absent | empty | Fresh install. Stamped at the current version; nothing runs. |
| absent | has data | Predates this mechanism. Treated as version 0 and fully migrated. |
| present, version < binary | — | Pending migrations applied in order. |
| present, version == binary, not migrating, no `applyingVersion` | — | Nothing to do. |
| present, version == binary, `migrating: true` | — | A newer build's migration, or a holder of this build that died before releasing. Waits; takes over only a claim of this build or an older one (see below). |
| present, not migrating, `applyingVersion` > binary | — | **Refuses to start** at once: a newer build's migration was started and not completed. See [Rolling back](#rolling-back). |
| present, version == binary, not migrating, `applyingVersion` <= binary | — | **Refuses to start**: an inconsistent marker that no service writes. |
| present, version > binary | — | **Refuses to start.** |
| present, `migrating: true`, heartbeat moving | — | Waits for the holder for as long as the heartbeat keeps moving, then proceeds. |
| present, `migrating: true`, heartbeat stopped for 60 s | — | Takes the migration over and resumes from the recorded version (see [A migration whose process has gone away](#a-migration-whose-process-has-gone-away)). |
| present, `migrating: true`, `migrationFailed: true` | — | **Refuses to start** at once. |
| present, `migrating: true`, no `claimToken` | — | A 1.16.0 claim. Waits, then fails after 5 minutes; never taken over. |
| present, `migrating: true`, `claimTargetVersion` > binary (or absent, at or above the binary's version) | — | A newer build's claim. Waits while it shows a sign of life; **never** takes it over or releases it. |

**A service never takes over or releases a claim aimed past its own schema version.** Before #331
an older build could take over a newer build's abandoned migration, find nothing of its own to
apply, release the claim, and serve data partly migrated to the newer schema.

**All of this happens after the service has bound its gRPC port**
([#293](https://github.com/osprey-dcs/dp-service/issues/293)). A service that is migrating, or
waiting for another process's migration, is up and reports `NOT_SERVING` on the gRPC health
service; every other call gets `UNAVAILABLE` with the reason. It does not serve until its own
startup has finished. A process that "refuses to start" in the table exits with status 1. Probe
configuration is in [running.md](../running.md#startup-health-and-kubernetes-probes).

The empty-versus-populated distinction matters and cannot be assumed either way. Treating "no marker"
as always-version-0 would make every fresh install replay an ever-growing migration list against empty
collections. Treating it as always-current would silently stamp a real unmigrated deployment as done —
exactly the failure the mechanism exists to prevent.

"Has data" is judged across every collection the services manage, and that deliberately includes
`bucketSpanVerification` — the marker written by the startup bucket-span check that #232 removed.
Nothing writes it any more and migration v5 drops it, but the name is kept as a legacy constant so
a database written by an earlier build is still classified correctly: one whose data collections
have been emptied by a purge, a retention wipe, or a partial restore may still carry that marker,
and it is proof the database has been served before. Counting it can only
push a database toward "populated", never toward "fresh", which is the safe direction: re-running
migrations against empty collections is harmless because every migration is idempotent, while a
legacy database mistaken for fresh is stamped as migrated with its migrations silently skipped.

**Restoring a backup into an empty database:** restore *first*, then start the service. A service
started against the empty database stamps it as a fresh install at the current version; restoring
older data underneath that marker afterwards leaves the database claiming to be migrated when it is
not. If this has already happened, delete the marker and restart — the runner will then see data with
no marker and migrate it correctly.

---

## Startup failures and what to do

### "database schema version N is newer than this service supports"

The database was written by a **newer build** than the one starting. Its data may already use fields
this binary does not understand.

**Fix:** deploy a service build of at least that schema version. Downgrade migrations are not
supported — if you must go back, restore a database backup taken at the older version.

### "schema migration version N (...) failed"

A migration failed partway. The migration claim is **deliberately left in place and marked
`migrationFailed`**, so every subsequent startup blocks rather than serving from a database in an
unknown state. A failed claim is never taken over by another process: the migration would fail
again.

The process whose migration failed reports the message above. Every other process, and every later
startup, reports *"schema migration version N failed in ... and its claim is held for an operator"*
with the stored failure message, at once and without waiting.

**Fix:**

1. Read the error in the service log, or `migrationFailedMessage` on the marker. It names the
   migration and the underlying cause.
2. Inspect the database and decide whether the migration partially applied.
3. Resolve the underlying problem, or restore from backup.
4. Clear the claim (below) and restart.

If the message ends *"The failure could NOT be recorded on the marker"*, the write that marks the
claim failed too, most likely in the same outage. That claim is not marked, so it reads as
abandoned and a starting process will take it over and run the migration again, at most three
times.

### "schema migration version N, newer than this service supports (M), was started on this database and not completed"

A build of schema version N (or later) started migration N and did not finish it: it failed, was
abandoned, or was stopped, and its claim was then released or cleared. The data may be partway
into a schema this build does not know, so it will not serve it. Deploy a build of at least
schema version N to resume the migration, or see [Rolling back](#rolling-back).

### "the schema version marker is inconsistent: it is at version N, not claimed, and records migration version M as started"

No service writes this state: `applyingVersion` at or below the recorded version on an unclaimed
marker. It follows a hand edit or a partial restore of `serviceMetadata`. Find out which of the
two is right (was migration M applied to the data or not?) and repair the marker by hand, with
every service stopped. If M was applied, remove `applyingVersion`; if not, set `version` below M
and leave `applyingVersion` for the next start to resume.

### "gave up waiting for the schema migration held by ...: it has shown no sign of life for 300s"

Another process holds the claim, and this one stopped waiting for it. Before
[#293](https://github.com/osprey-dcs/dp-service/issues/293) the message began *"timed out after
300s waiting"* and was raised five minutes after startup whatever the holder was doing. **The five
minutes now count from the last sign of life**, and a waiting service stays up, `NOT_SERVING`, for
as long as it keeps seeing one:

- the holder's heartbeat advancing (a migration that is running, however long it takes);
- the recorded schema version advancing;
- an operation of an abandoned claim still running on the server (the waiter takes over when it
  ends).

So this message no longer appears during a healthy long migration, and no restart is needed after
one. It means that for five minutes nothing told this process whether the migration is alive. The
rest of the message says which case this is.

**"... the check for its operations still running on the server failed."** The claim looks
abandoned, but the service could not list its own running operations, so it refused to take over.
Through mongos this is the missing `inprog` privilege; see
[the privilege a sharded deployment needs](#the-privilege-a-sharded-deployment-needs). Until it is
granted, clear the claim by hand (below).

**"The claim was neither released nor taken over in that time."** The heartbeat stopped and every
attempt to take the claim over was refused, which happens when several waiting processes keep
winning it from one another without finishing. Look at the other services' logs.

**"Its heartbeat has stopped ... but N operation(s) ... were still running on the server."** Rare
now, since a running operation keeps the waiter waiting; it needs the check to have stopped
reporting. The claim will be taken over by a starting process once the operation ends, so
restarting is enough. The message names the operation, how long it has run, and the
`db.killOp(...)` that ends it early. Ending v4's update early loses nothing (the takeover stamps
what is left); ending v5's aggregate discards its work, and the takeover starts that scan again.

**"gave up after 300s trying to claim the schema migration ..."** The marker was unclaimed but
other processes kept claiming it without completing it.

**"The claim has no heartbeat: it was written by a service build that predates migration
takeover."** A 1.16.0 process holds or left the claim. Nothing can tell whether it is alive, so it
is never taken over. Distinguish by hand:

```js
db.serviceMetadata.findOne({_id: "schemaVersion"}, {migrating: 1, migratingSince: 1, migratingHost: 1})
```

- `migratingSince` a few minutes ago, and the named host is running → a real migration; wait.
- `migratingSince` hours or days ago, or the named host is gone → a crashed process; clear the claim.

`migratingHost` is the JVM's runtime name (typically `pid@hostname`), so it identifies the process.

### A waiting service exited with "error reading schema version marker"

A waiting service reads the marker twice a second, for hours during a long migration. One failed
read (a primary election, a network blip) ends the wait: the service exits non-zero, its supervisor
restarts it, and it joins the wait again. Nothing is lost and nothing needs doing, unless it keeps
happening, in which case the database is the thing to look at.

### "the schema migration from version N has been abandoned by 4 processes in a row"

The claim was taken over three times and every process that held it went away without the schema
version advancing. It will not be taken over a fourth time. Something is ending the migrating
process each time, and another attempt would meet it again:

- a liveness or startup probe that kills the pod while it migrates: a gRPC probe that names no
  health service, or a startup probe that waits for `SERVING`. The port is bound and the `liveness`
  health name is `SERVING` throughout a migration, so a probe configured as in
  [running.md](../running.md#kubernetes-probes) does not do this;
- an out-of-memory kill, of the container or by `-XX:+ExitOnOutOfMemoryError`;
- the migration itself ending the process.

**Fix:** find and remove the cause first (the previous pods' exit reasons and logs say which), then
clear the claim (below) and restart. Clearing resets the count.

### "... The claim belongs to a build migrating to schema version N, newer than this service's"

A service of an older build waited on a newer build's claim that showed no sign of life for five
minutes. It does not take that claim over, so it exits; restarted, it waits again, `NOT_SERVING`
throughout. Deploy the newer build, which takes the claim over and completes the migration, or
roll back as described under [Rolling back](#rolling-back).

### "... is disabled, so this process waits on a claim at its own schema version and does not take it over"

With `MongoClient.runSchemaMigrationsOnStartup` disabled, a service never claims and never takes
over. A claim at its own schema version is therefore waited on, and if its holder died (a process
of this build that recorded its last migration and stopped before releasing), nothing clears it.
[Clear the claim](#clearing-a-stuck-migration-claim) by hand. With migrations enabled the same
claim is taken over after a minute and released.

### "... requires migration to N, but MongoClient.runSchemaMigrationsOnStartup is disabled"

Migrations are turned off but the database is not at the expected version. Disabling that setting
skips *applying* migrations; it does **not** skip the version check.

**Fix:** enable the setting, or apply the migration out of band, then restart.

### "schema migrations and the schema version check are not supported on the async mongo client"

A warning, not a startup failure. `MongoAsyncClient` has no synchronous database handle and so cannot
run the migration runner. It is not a second database — it connects to the same one the sync clients
do, and every deployed service runs a sync client that migrates it — so a process using it is not
skipping a migration that would otherwise happen.

What it *is* skipping is the version check: such a process cannot confirm the database matches the
schema its binary expects. That is acceptable only while the async client stays off every production
path, which it is today (`MongoIngestionHandler`'s async factory is commented out, and the only
construction is in a test).

**If you see this in a deployed service, treat it as a defect**: the version check must be
implemented for that client before it carries production traffic.

---

## A migration whose process has gone away

Before [#292](https://github.com/osprey-dcs/dp-service/issues/292), a process killed while it
migrated left its claim held forever, and every later startup failed until an operator cleared it.
The claim is now a lease. The migrating process increments `heartbeatSeq` every 10 seconds. A
starting process that finds the claim held watches that number; if it has not changed for 60
seconds, the holder is gone, and the waiting process takes the claim over and resumes from the
recorded version. Nothing compares clocks between hosts: the waiter measures the 60 seconds itself,
so it always waits that long, even for a process that died days ago.

Three things stop a takeover, and each is deliberate:

| The claim | What a starting process does |
|---|---|
| is marked `migrationFailed` | Refuses to start at once. A migration that threw would throw again. |
| has an operation still running on the server | Waits for it, for as long as it runs (checked every 5 s), then takes over. |
| has been taken over three times at this version | Refuses to start. See the "abandoned by 4 processes" failure above. |

**The second one matters on a large archive.** MongoDB does not stop an operation when its client
dies (measured: an `updateMany` and a `$group`/`$merge` aggregate both ran to completion after
`kill -9` of the client, on a standalone and through mongos). A takeover that started beside one
would add a second full scan of `buckets`, and a third after the next kill. Every operation a
migration issues therefore carries the comment `dp-schema-migration:<claimToken>`, and a process
about to take over first looks for any operation with that prefix:

```js
db.getSiblingDB("admin").aggregate([
  {$currentOp: {allUsers: false}},
  {$match: {"command.comment": /^dp-schema-migration:/, ns: /^dp\./}}
])
```

(`dp` is the service database name. Run it as the service user; `allUsers: false` lists that user's
own operations.) An `opid` it reports can be ended with `db.killOp(<opid>)` by a user allowed to;
through mongos the opid is a string such as `"shard01:12345"`.

A process that was only **stalled**, not dead, and is taken over, stops at its next write to the
marker and exits with *"another process ... took the schema migration over from this one"*. That is
the expected end of a displaced process, not a second failure.

**A probe configured for it no longer kills the migrating pod**
([#293](https://github.com/osprey-dcs/dp-service/issues/293)): the gRPC port is bound before the
migration starts, and the probes in [running.md](../running.md#kubernetes-probes) pass throughout.
A probe that is not configured that way still kills each migrating process in turn; each takeover
is killed the same way and the cap is reached. v4's update keeps the work of each attempt; v5's
aggregate starts over.

**A migrating process that is stopped on purpose is taken over the same way.** A `SIGTERM` (a node
drain, a restart) stops the service without touching the migration: its claim is left to go stale
and its operation is left running on the server. The next process waits for that operation and
then takes over, which uses one of the three takeovers for that schema version. So **do not restart
the migrating pod** to hurry it; three restarts at one version reach the cap.

### The privilege a sharded deployment needs

On a standalone or a replica set, any user may list its own operations and nothing needs granting.
**Through mongos, `$currentOp` is refused unless the user holds the `inprog` action**, own
operations included (measured on 8.0.26). Without it the check above cannot run, every takeover is
refused, and an abandoned claim needs the manual clear below, exactly as before #292. To enable
takeover on a sharded deployment, grant the service user the action once:

```js
db.getSiblingDB("admin").createRole({
  role: "dpMigrationInprog",
  privileges: [{resource: {cluster: true}, actions: ["inprog"]}],
  roles: []
})
db.getSiblingDB("admin").grantRolesToUser("<service user>", [{role: "dpMigrationInprog", db: "admin"}])
```

`inprog` lets that user see every user's running operations, not only its own. The service itself
only ever asks for its own.

**Every service start checks for this and says so.** A service that cannot run the check logs, at
`warn`, *"this service cannot take over an abandoned schema migration: ..."* with the reason, and
starts normally. Look for that line after deploying to a sharded cluster, so that the missing
grant is found then and not when a claim is stuck.

---

## Clearing a stuck migration claim

Needed after a failed migration, at the takeover cap, for a claim left by a 1.16.0 process, on
a sharded deployment without the `inprog` privilege, and, with migrations disabled, for a claim at
the services' own version whose holder died. An abandoned claim otherwise clears itself.

**First stop every service.** A service of an older build waiting on the claim serves the moment it
reads the claim clear, if nothing else stops it; a service of the claim's own build claims the
migration afresh.

**Then confirm no migration is running.** The holder must be gone (`migratingHeartbeat` not
advancing over 30 seconds, or for a 1.16.0 claim the named host not running), and no operation of
a previous holder may still be running on the server:

```js
db.getSiblingDB("admin").aggregate([
  {$currentOp: {allUsers: true}},
  {$match: {"command.comment": /^dp-schema-migration:/, ns: /^dp\./}}
])
```

(`dp` is the service database name.) Run this one as an administrator: `allUsers: true` lists every
user's operations and needs the `inprog` privilege on a standalone or replica set as well as
through mongos, where the service's own check above needs it only through mongos. It is the form
to use here because it does not depend on connecting as the service user. Without such a user, run
the `allUsers: false` query from
[A migration whose process has gone away](#a-migration-whose-process-has-gone-away) as the service
user instead.

Wait for anything this lists to finish, or end it with `db.killOp(<opid>)`. An operation started by
1.16.0 carries no comment; look for a long-running `update` or `aggregate` on `buckets` instead.
Then:

```js
db.serviceMetadata.updateOne(
  {_id: "schemaVersion"},
  {
    $set: {migrating: false},
    $unset: {
      migratingSince: "", migratingHost: "",
      claimToken: "", heartbeatSeq: "", migratingHeartbeat: "", takeoverCount: "",
      claimTargetVersion: "",
      migrationFailed: "", migrationFailedVersion: "", migrationFailedMessage: ""
    }
  }
)
```

Unset every field, as shown, **and leave `applyingVersion` alone.** It records that a migration
was started and not completed, which stays true after the claim is cleared; a build of that
migration's version or later resumes it and removes the field. Removing it by hand is part of a
rollback, under [Rolling back](#rolling-back), and nothing else. (The command in the 1.16.0 version of this document unset only the
first two. A marker cleared that way is still claimed correctly by this build, which removes the
rest itself.)

**After the 1.16.0 form of the clear, do not let a 1.16.0 process claim the migration.** That form
leaves `claimToken` and `heartbeatSeq` on the marker, and a 1.16.0 claim does not remove them. The
claim then carries a token whose heartbeat never moves, and a process of this build takes it over
after 60 seconds although the 1.16.0 migrator is alive: its operations carry no comment, so the
check for running operations does not see them. The two then migrate at once. Use the command
above, which removes the token, or upgrade every service before restarting.

Then restart the service. It re-reads the version and resumes from wherever the interrupted run
actually got to — the version advances after *each* migration, not once at the end, so a crash partway
through a multi-migration upgrade leaves the version at the last one that completed.

Every migration is also individually idempotent, so re-running one that had already finished is safe.

**Clearing the claim of a process that is alive stops that process**, whichever form of the clear
was used. It finds its claim gone at its next write to the marker and exits with *"the migration claim was cleared or released while this process held
it"*. The operation it had already sent keeps running on the server. A 1.16.0 process is not
stopped this way; it carries on and records its versions.

---

## What a running service does when a migration starts

From the release that carries #331, every service that uses MongoDB reads the schema version
marker every five seconds while it serves, the first time as soon as it is ready. It **leaves
service** when the marker shows a migration claim, an `applyingVersion`, a version other than its
own, or no marker at all:

1. it logs the reason at `error` (`leaving service: ...`), reports `NOT_SERVING` on every health
   name (`liveness` included), and refuses new calls with `UNAVAILABLE`;
2. it cancels every open call, ingestion streams included: a producer sees its stream end with
   `CANCELLED`;
3. it drains its request handler: requests already queued or running are completed, within ten
   seconds, after which anything still running is interrupted;
4. it exits with **status 4**.

Restarted, it goes through the startup check: it waits `NOT_SERVING` while the migration runs,
serves again if the claim is released at its own version, and refuses (status 1) once the version
has passed its own or a newer migration is recorded as started. Under Kubernetes the old pod
restarts in place, reports `NOT_SERVING`, and is replaced when the rollout completes. That is the
expected end state: that build cannot serve that schema.

A read of the marker that fails (MongoDB unreachable, an election) changes nothing; it is logged at
`warn`, and `dp_schema_watch_read_age_seconds` shows how long the watch has been blind
([metrics.md](../metrics.md#startup-and-schema-migration-metrics-all-services)).

**The migrating process waits a minute first.** After it claims an unclaimed marker, and before its
first change to the data, it waits 60 seconds with its heartbeat running, reporting
`dp_schema_migration_active` 1. That is the time a running service needs to see the claim and
drain. It does not wait after taking over an abandoned claim, which follows at least a minute
without a heartbeat anyway.

**What this does to availability.** With these services running, a rolling update across a schema
change takes the old build out of service at the claim, for the whole migration, which on a large
archive is hours. Upgrading one service across a schema change while the others run does the same
to the others. Before #331 the old processes went on serving, unsafely, until they were replaced;
the upgrade looked as if it had no downtime. Both outcomes are correct now, since no process can
safely serve the database during the migration, but they are an outage, so plan the upgrade as
one: [stop everything](#the-rule-stop-every-service-before-an-upgrade-that-changes-the-schema).

---

## Rolling back

**Once a migration has started, the previous build will not start against the database.** The
marker's `applyingVersion` names the migration that was started and not completed, and a build
whose schema version is below it refuses, whether or not the claim was released or cleared. Before
#331 the previous build served the partly migrated data instead.

A migration that failed or was abandoned **during its one-minute quiet period** has changed nothing
and left no `applyingVersion`: [clear the claim](#clearing-a-stuck-migration-claim) and start the
previous build.

Otherwise there are three ways forward. **Stop every service first in each case.**

- **Fix forward.** Deploy the new build, or a corrected one. It resumes the migration from the
  recorded version (every migration may be re-run) and removes `applyingVersion` when it records it.
- **Restore** the database from a backup taken at the previous version, then remove
  `applyingVersion` if the restored marker carries one, and start the previous build.
- **Remove `applyingVersion` by hand and start the previous build**, only when the migration's own
  documentation (its release note and its note in [Migration history](#migration-history)) says
  the previous build may serve its partly applied state. An additive migration, one that seeds a
  new collection or adds a field the previous build ignores, can say so; one that rewrites or
  removes what the previous build reads cannot. A migration that says nothing about it is a no.

```js
db.serviceMetadata.updateOne({_id: "schemaVersion"}, {$unset: {applyingVersion: ""}})
```

A migration started by 1.16.0, or by any build released before #331, records no
`applyingVersion`, and a partial one is invisible; another reason
[the rule](#the-rule-stop-every-service-before-an-upgrade-that-changes-the-schema) is not optional.

---

## Before a release upgrade

Take a restorable backup first. There are no downgrade migrations, and a binary rolled back to the
previous release does not refuse a migrated database — it misreads it (a renamed field reads as
absent, a dropped marker collection re-triggers work the old build did at startup). Restoring the
pre-upgrade backup is the only supported way back, and it discards anything written after the
upgrade began. Rehearse the migrations against a restored copy beforehand:
[schema-migration-rehearsal.md](schema-migration-rehearsal.md).

### Upgrading to a release that changes the schema

A release note says when a release changes the schema. For one that does, on Kubernetes:

1. **On a sharded deployment, confirm the services can take a migration over.**
   `dp_schema_migration_takeover_enabled` must be 1 on the running services. If it is 0, grant
   [the privilege](#the-privilege-a-sharded-deployment-needs) first. (The gauge exists from the
   release that introduced #293; on an earlier one, check for the privilege directly.)
2. **Stop every dp service.** Scale all four Deployments to zero and wait until their pods are
   gone.
3. **Deploy the new version and scale up.** One pod claims the migration. The others come up
   `NOT_SERVING` and wait for it.
4. **Watch it, and leave it alone.** `dp_schema_migration_active` is 1 on the pod that is
   migrating, `dp_service_init_elapsed_seconds` climbs on all of them, and the migrating pod's log
   names each migration as it starts. Do not restart the migrating pod: each restart uses one of
   three takeovers.
5. **The upgrade is complete when `dp_service_ready` is 1 on every service.**

Outside Kubernetes the steps are the same: stop all the service processes, start the new ones,
and wait for each to log `service ready`.

**Step 2 is [the rule](#the-rule-stop-every-service-before-an-upgrade-that-changes-the-schema),
and neither a rollout strategy nor #331's safety net replaces it.** `strategy: Recreate` stops the
old pods of one Deployment before starting its new ones, but each service is its own Deployment:
the new pod of one service claims the migration while the old pods of the other three are still
serving. A `RollingUpdate` is worse, since it keeps even the same service's old pod serving until
the new one is ready, which is after the migration. An old ingestion process that writes a bucket
after migration v5 has seeded `pvStats` leaves that bucket invisible to queries. Services of a
build carrying #331 leave service when the claim appears, which narrows that window without
closing it.

## Concurrent startup

The documented deployment starts three service processes (ingestion, query, annotation) against one
database, and each initializes every collection. So more than one process can reach the migration
runner at the same time — this is the normal case, not an edge case.

One process wins an atomic claim on the marker and migrates; the others wait, up and
`NOT_SERVING`, for as long as the migration shows it is alive, then proceed once the version is
current. No coordination between service processes is needed, and their start order does
not matter. If the process that won goes away, one of the others takes the migration over (see
[A migration whose process has gone away](#a-migration-whose-process-has-gone-away)).

A migration holds no database-wide lock. Services that have not yet completed startup are not
serving. A service already serving leaves when it sees the claim, if it is of a build carrying #331
([What a running service does](#what-a-running-service-does-when-a-migration-starts)); an older one
goes on reading and writing through the migration. **Stop the services before an upgrade that
changes the schema** rather than relying on either: the claim protects against two concurrent
*migrations*, and the watch narrows, but does not close, the window for a service writing through
one.

---

## Configuration

| Key | Default | Effect |
|---|---|---|
| `MongoClient.runSchemaMigrationsOnStartup` | `true` | Whether pending migrations are applied. |
| `MongoClient.schemaMigrationHeartbeatIntervalSeconds` | `10` | How often the migrating process increments its heartbeat. |
| `MongoClient.schemaMigrationStaleAfterSeconds` | `60` | How long a waiting process must see no heartbeat before it takes the migration over. |

Environment overrides: `DP_MONGO_RUN_SCHEMA_MIGRATIONS_ON_STARTUP`,
`DP_MONGO_SCHEMA_MIGRATION_HEARTBEAT_INTERVAL_SECONDS`,
`DP_MONGO_SCHEMA_MIGRATION_STALE_AFTER_SECONDS`.

The two lease settings are checked at every startup, whether or not a migration is pending. The
service refuses to start if the interval is below 1, if stale-after is below three intervals (one
slow heartbeat would read as a dead process), or if stale-after is not below the five-minute claim
wait (a waiting process would give up on an abandoned migration before it could see that the
claim was stale). The takeover cap (three per schema version) and the claim wait (five minutes
without a sign of life from the migration) are not configurable.

Setting it to `false` skips *applying* migrations, not the version check — a service whose expected
version does not match the database still refuses to start. Use it only when migrating out of band.

---

## Migration history

| Version | Change | Notes |
|---|---|---|
| 1 | Rename annotation `comment` → `description`; replace its text index | [#248](https://github.com/osprey-dcs/dp-service/issues/248) Phase 1 |
| 2 | Normalize annotation `tags` to lowercase/deduplicated/sorted | [#248](https://github.com/osprey-dcs/dp-service/issues/248) Phase 2 |
| 3 | Canonicalize annotation `dataSetIds`/`annotationIds` to lowercase hex | [#248](https://github.com/osprey-dcs/dp-service/issues/248) Phase 2 review |
| 4 | Stamp `_t` discriminator on legacy bucket and calculations columns | [#248](https://github.com/osprey-dcs/dp-service/issues/248) Phase 4. **One-time full scan of `buckets`** — see note. |
| 5 | Seed per-PV `pvStats.maxBucketSpanSeconds` from `buckets`; drop `bucketSpanVerification` | [#232](https://github.com/osprey-dcs/dp-service/issues/232). **One-time full scan of `buckets`** — see note. |

### Note on version 1

MongoDB permits only **one text index per collection**. The old index (text over
`name`/`comment`/`event.description` plus ascending `ownerId`) must therefore be dropped before the
replacement can be created — otherwise index creation fails with `IndexOptionsConflict`. The migration
runs ahead of all index creation for this reason.

The migration identifies that index by the presence of `comment` in its `weights` document, not by
name and not by key. A text index's stored key is `{_fts: "text", _ftsx: 1, ownerId: 1}` with the
indexed fields moved into `weights`, so the old and new indexes have *identical* keys, and an index
created under a non-default name would be missed by a name match.

Verify afterwards:

```js
db.annotations.getIndexes().map(i => ({name: i.name, weights: i.weights}))
db.annotations.countDocuments({comment: {$exists: true}})   // expect 0
```

If the migration reports documents carrying **both** `comment` and `description`, it stops rather than
renaming — `$rename` would overwrite the existing description and destroy data. Find them with:

```js
db.annotations.find({comment: {$exists: true}, description: {$exists: true}})
```

Resolve each by hand, then restart.

### Note on version 2

Annotation saves normalize tags (lowercase, deduplicated, sorted) as of #248 Phase 2, matching the
pvMetadata and configuration collections. This migration brings previously stored annotation tags
into line: without it, a stored mixed-case tag can never be matched by a normalized `TagsCriterion`
value — a silent empty result, not an error. The migration is a no-op scan on databases whose
annotations carry no tags or only already-normalized tags.

Verify afterwards:

```js
db.annotations.find({tags: {$exists: true}}, {tags: 1})   // all lowercase, sorted, no duplicates
```

### Note on version 3

Annotation reference ids (`dataSetIds`, `annotationIds`) are matched as **strings** by
`deleteDataSet`'s referential-integrity check and the `queryAnnotations` dataSets/annotations
criteria, while save validation parses them as binary ObjectIds, which accept either hex case. A
reference stored in a case variant therefore passed validation but was invisible to every
string-matched check — `deleteDataSet` could remove a dataset such an annotation still references.
Saves canonicalize to the lowercase hex form `ObjectId.toHexString()` emits as of the #248 Phase 2
review fixes; this migration canonicalizes previously stored references.

An entry that is not parseable as an ObjectId at all is left unchanged and logged: it can never have
referenced a real document, so rewriting it would destroy evidence without fixing anything.

Verify afterwards:

```js
db.annotations.find({$or: [{dataSetIds: /[A-F]/}, {annotationIds: /[A-F]/}]})   // expect none
```

### Note on version 4

Embedded column documents written before rel-1.13.0 predate the `_t` class discriminator that
[#173](https://github.com/osprey-dcs/dp-service/issues/173) introduced, and #173 shipped no
migration because this mechanism did not exist yet. The stored shape is otherwise identical to the
current one, but the POJO codec cannot decode a discriminator-less entry under the abstract field
type both storage sites now declare. For **buckets** the failure is fully silent: the decode error
escapes the query dispatchers mid-cursor and the client receives *zero buckets with no error* —
indistinguishable from "no data in range" — for any query covering a pre-1.13 bucket. For
**calculations**, the #248 Phase 4 retype of frame columns would make pre-1.13 calculations
unreadable the same way. This migration stamps `_t: "dataColumn"` on every embedded legacy column
missing it, in both collections.

**Expect a long run on a large archive.** There is no index on `dataColumn._t`, so the buckets
update is a one-time full collection scan — minutes to perhaps an hour at tens of millions of
buckets. Two operational consequences:

- **Waiting services wait for it.** While the elected process migrates, the other services are up
  and `NOT_SERVING`, and start serving when it finishes; nothing needs restarting. (Builds before
  [#293](https://github.com/osprey-dcs/dp-service/issues/293) gave up after five minutes and had
  to be restarted.) Do **not** clear the claim while the migrating host is alive.
- **If the migrating process is killed**, a waiting process takes the migration over once the
  killed process's update has finished on the server. That update keeps stamping after its client
  is gone, so the takeover's own update finds little or nothing left to do.
- Buckets that never held an embedded column subdocument (the v1 storage shape) and columns already
  stamped by 1.13+ builds are untouched; a re-run matches nothing.

Verify afterwards:

```js
db.buckets.countDocuments({dataColumn: {$exists: true}, "dataColumn._t": {$exists: false}})   // expect 0
db.calculations.countDocuments({dataFrames: {$elemMatch: {dataColumns: {$elemMatch: {_t: {$exists: false}}}}}})   // expect 0
```

### Note on version 5

[#232](https://github.com/osprey-dcs/dp-service/issues/232) replaced the startup full-collection
scan for the longest stored bucket (the `bucketSpanVerification` marker) with a per-PV statistic,
`pvStats.maxBucketSpanSeconds`, that the ingestion service records as it writes buckets. The query
side now derives the `firstTime` lower bound of every bucket time-range filter from that value, and
a PV with **no** `pvStats` document is treated as having a span of zero. Without a seed, every bucket
written before the upgrade would be invisible to any query whose window begins after the bucket's
first second — until the PV happened to ingest a bucket at least as long, which for a retired or
slowly sampled PV is never. This migration seeds `pvStats` from the existing archive in one
server-side pipeline (`$group` by `pvName` taking the `$max` span, then `$merge` into `pvStats`
keeping the larger of any stored and computed value), and drops the `bucketSpanVerification`
collection, which nothing reads or writes any more.

**Expect a long run on a large archive.** The seed is a one-time full scan of `buckets` — the same
order of work as v4, with the same operational consequence: the other services wait,
`NOT_SERVING`, until the migrating process finishes. Follow the v4 guidance above, and do **not**
clear the claim while the migrating host is alive. Memory is bounded by the
number of distinct PVs, not the number of buckets.

**If the migrating process is killed**, its aggregate still runs to completion on the server and
writes `pvStats`; a waiting process takes the migration over only after it ends, and then runs the
whole scan again, because the pipeline is not resumable. The second run changes nothing (`$max`),
but it costs a second full scan. Avoid killing a v5 migrator.

**Stop every service.** A pre-upgrade ingestion process still writing after the seed has run
produces buckets no statistic covers, and a bucket longer than its PV's recorded span is skipped by
any query whose window begins after the bucket starts. The migration claim coordinates only the
processes that are *starting*; it does nothing to a pre-upgrade process already running, which
keeps serving against the schema the migrations change underneath it — after v1, a still-running
1.15 annotation service reads every annotation's comment as empty. If a full stop is impossible,
upgrade ingestion first and let it run the migrations, but stop or upgrade the query and annotation
services before it starts. An upgraded ingestion service against a not-yet-*started* query or
annotation service is harmless; against a still-*running* 1.15 one it is not.

A PV is left **without** a `pvStats` document — span zero, the same as a PV never seen — when every
one of its buckets is unusable for the measure: no `dataTimestamps` subdocument, or `lastTime`
before `firstTime`. No readable data is lost by that: a bucket without timestamps cannot be
deserialized on the query path in any case, and an inverted bucket still satisfies the overlap test
whenever it did before. A bucket whose `pvName` is missing, null, or not a string is skipped in the
same way, before grouping: such a value cannot be a `pvStats` `_id`, and the server would reject the
whole seed rather than that one bucket — and nothing readable is lost there either, since every
bucket query filters on `pvName`, so a bucket without a usable one is unreachable regardless. A PV
with at least one well-formed bucket is seeded normally.

Verify afterwards:

```js
db.pvStats.countDocuments()                                    // expect db.buckets.distinct("pvName").length, less any PV skipped as above
db.pvStats.find().sort({maxBucketSpanSeconds: -1}).limit(5)    // the longest recorded spans
db.getCollectionNames().includes("bucketSpanVerification")     // expect false
```

**If buckets are ever written by anything other than the ingestion service** — a direct Mongo
import, a restore that adds buckets — that writer must raise the affected PVs' statistics too, or
those buckets are subject to the same invisibility. The recourse is one write per PV, with no
restart:

```js
db.pvStats.updateOne({_id: "<pvName>"}, {$max: {maxBucketSpanSeconds: NumberLong("<seconds>")}}, {upsert: true})
```

or re-run the seed pipeline by hand (it is idempotent; the runner will not re-run it once version 5
is recorded). **Lowering or removing a value by hand requires an ingestion restart**: the ingestion
process caches a per-PV watermark and skips writes the collection would then no longer reflect.

---

## Adding a migration (developers)

1. Implement `Migration` in `common/mongo/migration/migrations/`, named `V<n><WhatItDoes>`.
2. Operate on `MongoDatabase` and raw `Document` only — **never** the POJO document classes. The codec
   registry is bound to the *current* class shape, while a migration by definition reads documents
   written under a previous one.
3. Make it idempotent, and say why in the class Javadoc. The runner cannot enforce this.
4. **Make it safe to run late and beside another run of itself**, and say why in the Javadoc.
   Idempotent is not enough. A migrating process that stalls is taken over; its operation and the
   new holder's then run at once, and its migration can finish after later migrations have been
   applied and the services have started. Filter every write on the state it was computed from (an
   absent field, the value that was read), or make it monotone (`$max`). A read followed by a write
   filtered on `_id` alone overwrites whatever a save path stored in between, with no error; v2 and
   v3 shipped that way and were corrected under #292.
5. **Pass `context.operationComment()` to every operation**, on every driver call that takes a
   comment. That is how a takeover sees an operation of a previous holder still running on the
   server. `MigrationOperationCommentTest` fails a migration that issues an uncommented command
   other than `dropIndexes` and `drop`; add the migration's expected commands and fixture data
   there. In driver 5.4.0 `createIndexes` cannot carry a comment, and an index build on `buckets`
   is long and survives its client: a migration that needs one needs its own design for this
   first.
6. Add it to `SchemaMigrationRunner.MIGRATIONS` and bump `SCHEMA_VERSION`.
7. **Say what the previous build does around it** (#331), in the Javadoc and again in the release
   note: what a write from the previous build does if it lands during the migration (tolerated, or
   the reason the release note insists every service is stopped first), and whether the previous
   build may serve the migration's partly applied state, which an operator reads before
   [rolling back](#rolling-back) by removing `applyingVersion`. Silence means no.
8. Add a test covering the change, the no-op case, and applying it twice.
9. Add a row to the history table above.

Index drops belong in migrations rather than in a startup reconciliation pass. Reconciliation would
drop an index an operator added deliberately for an ad-hoc query, with no record of what was removed.
The `createMongoIndex*` methods stay purely additive.
