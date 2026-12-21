# Release Notes — next release (unreleased)

**This is the working draft for the next release. It is not a release note yet.**

Sections accumulate here as tickets land, so the content is written while it is fresh and gets
reviewed in the PR that causes it. At release time this file is renamed to
`doc/release-notes/rel-<version>.md` and finished — see **Cutting the release** at the bottom.

**The version of the upcoming release is deliberately not named anywhere in this file**, in its
filename or in its prose. `release.yml` resolves the notes path strictly from the tag
(`doc/release-notes/${GITHUB_REF_NAME}.md`), so a file committed under a guessed version is both
stranded and a failed release-notes check on the tag that does ship. Past versions are named
freely where they are the point — "published through 1.16.0" is a durable fact about what shipped,
not a guess about what is about to.

Nothing here should assert what *else* the release contains, either: that is knowable only once
the release is cut, and a stale claim in a file that already looks finished is not something the
person cutting the release has any reason to re-read.

## Contents

- [Signed release artifacts (Issue #221)](#signed-release-artifacts-issue-221)
- [Database credentials removed from the startup log (Issue #316)](#database-credentials-removed-from-the-startup-log-issue-316)
- [Services exit when they run out of memory (Issue #314)](#services-exit-when-they-run-out-of-memory-issue-314)
- [Sample queries read long ranges in bounded memory (Issue #314)](#sample-queries-read-long-ranges-in-bounded-memory-issue-314)
- [Empty `querySamplesStream` results honor flow control (Issue #324)](#empty-querysamplesstream-results-honor-flow-control-issue-324)
- [An interrupted schema migration recovers by itself (Issue #292)](#an-interrupted-schema-migration-recovers-by-itself-issue-292)
- [Services bind their port before initializing, and serve gRPC health (Issue #293)](#services-bind-their-port-before-initializing-and-serve-grpc-health-issue-293)
- [A serving service leaves when the schema is being migrated (Issue #331)](#a-serving-service-leaves-when-the-schema-is-being-migrated-issue-331)
- [A request that fails inside the service is answered with a status (Issue #320)](#a-request-that-fails-inside-the-service-is-answered-with-a-status-issue-320)
- [The query response size setting takes effect (Issue #322)](#the-query-response-size-setting-takes-effect-issue-322)
- [Cutting the release](#cutting-the-release)

---

## Signed release artifacts (Issue #221)

The checksum published with previous releases established integrity but not origin. It was
written by the same job, with the same token, to the same release page as the jar it described —
so anyone able to replace the jar could replace the checksum sitting next to it.

This release adds a keyless Sigstore signature over `SHA256SUMS`, and one over the container
image (below). The first binds the jar to the repository, workflow file, tag, and source commit
that produced it. There is no key to distribute,
rotate, or leak: the signing identity is a short-lived certificate issued to the GitHub Actions
run itself and recorded in the public Rekor transparency log.

The release workflow is now split into three jobs. `build` runs the full build and test suite with
read-only permissions. `sign` holds the OIDC signing token, but checks out no code and runs nothing
from the repository: it checksums and signs only what `build` handed over. `publish` can write to
the release but holds no signing token. Publishing is gated on a `rel-*` tag push, so the
`workflow_dispatch` rehearsal trigger added alongside it is structurally incapable of publishing.

**The asset names change.** A scripted download of `dp-service-<version>.jar.sha256` will get a
404 against this release. Published assets are now:

```
dp-service-<version>.jar
SHA256SUMS
SHA256SUMS.cosign.bundle
```

### Verifying the jar

Download the three assets into a single directory with no subdirectories, then:

```bash
sha256sum -c SHA256SUMS
```

`SHA256SUMS` does not list itself or `SHA256SUMS.cosign.bundle`, so `sha256sum -c` says nothing
about either. What protects them is the signature: `cosign verify-blob` below checks the bundle
against `SHA256SUMS`, and the checksum in turn covers the jar.

To verify the signature, install [cosign](https://docs.sigstore.dev/cosign/system_config/installation/)
**v3.1.3 or later** — v3.1.2 and earlier (and v2 releases before v2.6.5) have a verification flaw
([GHSA-fx35-mq7g-6g98](https://github.com/sigstore/cosign/security/advisories/GHSA-fx35-mq7g-6g98))
that lets a substituted bundle skip the identity checks. Then run, with `<version>` replaced by the
release you downloaded:

```bash
cosign verify-blob \
  --bundle SHA256SUMS.cosign.bundle \
  --certificate-identity 'https://github.com/osprey-dcs/dp-service/.github/workflows/release.yml@refs/tags/rel-<version>' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-github-workflow-trigger push \
  SHA256SUMS
```

Expect `Verified OK`.

Keep every identity flag exactly as written:

- `--certificate-identity` is an exact match on this repository, the `release.yml` workflow file,
  and the one tag being verified. A pattern accepting any `rel-` tag would also accept an older
  release's genuine `SHA256SUMS` and bundle substituted for this one's. A loosened or unanchored
  pattern would accept a valid signature made by any workflow in any repository — the usual way
  this check ends up passing while proving nothing.
- `--certificate-github-workflow-trigger push` requires the signature to come from the tag push
  that published the release. A manual run of the same workflow against the tag would carry the
  same identity; the release workflow refuses such runs, and this flag is what makes a verifier
  independent of that.

Full instructions, including what the signature proves that the checksum does not, are in
[`README.env`](https://github.com/osprey-dcs/dp-service/blob/main/README.env).

### Checksum path fixed

The `.sha256` files published through 1.16.0 recorded the jar's path as
`release/dp-service-<version>.jar`, because the workflow generated them from the repository root.
A consumer who downloaded the jar and its checksum into one directory and ran `sha256sum -c` got:

```
sha256sum: release/dp-service-<version>.jar: No such file or directory
```

unless they first recreated a `release/` subdirectory. `SHA256SUMS` is generated from inside the
artifact directory and records bare filenames, so it verifies where the files actually land.

### Container image: signed, and published only from releases

The container image `ghcr.io/osprey-dcs/dp-service` is now signed the same way, by digest, by the
`release-image.yml` workflow. Its identity names that workflow file, not `release.yml`, so the
jar's verify command does not apply to the image.

The image package is private to the osprey-dcs organization, so pulling or verifying it needs
`docker login ghcr.io` with a GitHub account that has read access to it (a token with the
`read:packages` scope); cosign uses the same credentials. Without it both fail with a 401, which
is an access error, not a signature failure. Then pull the release tag and verify it:

```bash
cosign verify \
  --certificate-identity 'https://github.com/osprey-dcs/dp-service/.github/workflows/release-image.yml@refs/tags/rel-<version>' \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-github-workflow-trigger push \
  ghcr.io/osprey-dcs/dp-service:rel-<version>
```

Image verification needs **cosign v3.1.3 or later**, the same minimum as the jar. The signature is
stored as an OCI referrer, and cosign v2 reports `no signatures found` against a correctly signed
image. The identity flags carry the same meaning as the jar's above. `:latest` moves on every
release, so verifying `:latest` verifies whatever it points at *now*: verify and deploy by digest.
The image is a separate build of the same tagged source and does not contain the release-page jar. Full
instructions are in the "Container Image" section of
[`README.env`](https://github.com/osprey-dcs/dp-service/blob/main/README.env).

Changes to how the image is published:

- **BEHAVIOR CHANGE: only a `rel-*` tag publishes an image.** Previously a push of *any* tag built
  and pushed an image under that tag's name and moved `:latest` to it. Anyone who relied on another
  tag (a `v1.14`-style tag, say) producing an image no longer gets one.
- **`:latest` moves only on a release.** A manual `workflow_dispatch` of the image workflow never
  moves `:latest`, even when it targets a tag. Previously a non-dry-run dispatch against any tag
  did. A publishing dispatch against a tag ref, or one whose image tag (`image_tag`, else `tag`) is
  `latest` or `rel-*`, is now refused outright.
- **A publishing dispatch builds only the commit it was dispatched on.** Its signature names that
  commit as the source, so the `ref` and `tag` inputs, which build some other source, are now
  refused unless `dry_run` is set. To publish a test image of a commit, dispatch against a branch
  at that commit.
- **The image release fails, rather than falling back, when dp-grpc is not tagged.** An image built
  for `rel-<version>` is built against dp-grpc `rel-<version>` or not at all, as the jar already
  was; the tag must also match the POM's version and `dp-grpc.version`. Previously the image
  workflow fell back to another dp-grpc tag or to `main` and published anyway, and the `Dockerfile`
  fell back to dp-grpc's default branch whenever its clone failed. Both fallbacks are gone.
- **The image is built from the exact source that passed the tests.** The test run and the
  push-and-sign run are now separate jobs, and the second builds the dp-service and dp-grpc
  commits the first tested rather than re-resolving a branch or tag name.
- **A manual image dispatch now defaults to dp-grpc `rel-<dp-grpc.version>`**, falling back to
  `main` with a warning, instead of always `main`. Set `dp_grpc_ref` explicitly to override.

### Upgrade items

1. **Update any scripted download of the `.sha256` file.** `dp-service-<version>.jar.sha256` no
   longer exists; `SHA256SUMS` replaces it.
2. **Drop any workaround for the checksum path.** If a script recreated a `release/` subdirectory
   to make `sha256sum -c` succeed, remove it.
3. **Stop relying on non-`rel-*` tags for images.** Only release tags publish to
   `ghcr.io/osprey-dcs/dp-service`.
4. **Optionally, start verifying the signatures**, on the jar and on the image. It is a new
   capability, not a new requirement.
5. **Rebuilding the image with `docker build` passes `DP_GRPC_REF` to a fetch with no fallback.**
   A branch, tag, or commit SHA works; a ref dp-grpc does not have now fails the build instead of
   building dp-grpc's default branch.

---

## Database credentials removed from the startup log (Issue #316)

Every service logged its MongoDB connection string at startup, username and password included, in
two `info` lines:

```
ConfigurationManager - initialize dp configuration: {MongoClient.uri=mongodb://<user>:<password>@...}
MongoClientBase - mongo client init connectString: mongodb://<user>:<password>@...
```

Both lines now show the connection string with its credentials replaced by `<redacted>`; the hosts
and options are still logged. The same redaction applies to the `debug` lines that print the
configuration file's properties and the JVM system properties, to the line that reports a `-Ddp.*`
command-line override, and to any configuration value whose key names a secret (for example a key
containing `password`, `secret` or `token`). Connection-string options that carry a secret are
redacted too: the whole `authMechanismProperties` value (which holds `AWS_SESSION_TOKEN` under
MONGODB-AWS authentication) and any option whose name names a secret.

**Recommended action: rotate the database password.** Logs written by earlier versions contain it.
Anyone with read access to those logs, or to wherever they are shipped and retained, has been able
to read it, and upgrading does not remove it from logs already written. After upgrading, change the
password of the MongoDB user in `MongoClient.uri` (`DP_MONGO_DB_URI`), and consider purging or
restricting the retained logs of earlier versions.

This affects every release that has these log lines, 1.16.0 included.

---

## Services exit when they run out of memory (Issue #314)

**Behavior change: a service that runs out of heap now exits with status 3 instead of staying
up.** Run each service under a supervisor that restarts it on a non-zero exit.

Previously an `OutOfMemoryError` inside a request permanently ended the worker thread that hit it.
The service kept running and kept accepting requests, but with fewer workers each time, and once
the last one was gone every request waited until the client gave up. Nothing in the service's
health or metrics showed it, and only a restart recovered it.

What changed:

- A handler worker now survives anything a request throws, so a failing request can no longer
  reduce the service's capacity.
- An `OutOfMemoryError` or other JVM-level failure during a request halts the process. A JVM that
  has run out of memory on one thread has usually failed on others too (in the reported incident
  the MongoDB driver's monitoring thread died at the same moment), so a restart is the only state
  that can be trusted. `StackOverflowError` is the exception: it is confined to one request, and
  the service continues.
- The container image sets `-XX:+ExitOnOutOfMemoryError` through `JAVA_TOOL_OPTIONS`. That flag
  is the primary mechanism: it exits the moment the JVM runs out of memory, on any thread, and the
  built-in exit above is the backstop for a launch without it. **If your deployment sets
  `JAVA_TOOL_OPTIONS` itself, your value replaces the image's: add the flag to it.** If you start
  the services with your own `java` command, add the flag there.
- A `querySamples` request that failed this way reported `Self-suppression not permitted` in its
  error response and in the log. That message hid the real cause and no longer appears.

Details, including how to capture a heap dump, are in
[Running: out-of-memory behavior](https://github.com/osprey-dcs/dp-service/blob/main/doc/running.md#out-of-memory-behavior).

This applies to all services, since they share the worker pool. For ingestion, an exit loses
requests that were acknowledged but not yet written, as any other crash does.

---

## Sample queries read long ranges in bounded memory (Issue #314)

`querySamples` and `querySamplesStream` no longer run the query service out of memory on a long
time range. The API and the data returned are unchanged.

Previously these methods retrieved the range in time slices and buffered each slice before
sending any of it. The slice length adapted to the data, and a stretch with few samples made it
grow, so the dense data after a quiet stretch was buffered in very large pieces. A few concurrent
long-range streams were enough to exhaust the heap.

They now read each PV's stored buckets once, in time order, and send each row as soon as it is
complete. What a request holds in memory is the buckets overlapping its current position and one
outgoing message, however long the range.

Measured with a benchmark modelled on the reported request (four concurrent streams over 4,000,000
samples of one PV, the range beginning two years before the first sample, 100 rows per message),
on a development machine with a local MongoDB:

| Query service heap | Before | After |
|---|---|---|
| 512 MB | out of memory; no stream received a message | all streams complete in 2.2 s; first message after 0.13 s |
| 4 GB | all streams complete in 10.8 s; first message after 5.9 s | all streams complete in 2.2 s; first message after 0.12 s |

Your figures will depend on your data and deployment. The benchmark is
`BenchmarkQuerySamplesStreamLongRange`, described in
[`doc/benchmark-overview.md`](https://github.com/osprey-dcs/dp-service/blob/main/doc/benchmark-overview.md).

What you may notice:

- **A page of `querySamples` limited by message size may hold fewer rows than before.** The page
  size is now checked against an upper bound on the size of the message being built, the same
  bound `querySamplesStream` already used. The previous check counted value bytes only and could
  produce a response larger than the configured message size. Paging with `nextPageToken` returns
  the same rows in total. A page limited by `limit` is unchanged.
- **A `querySamplesStream` message limited by message size holds more rows over many PVs.** The
  size bound counted every column's name once per row; it now counts it once per message. For
  20-character PV names and numeric values that is roughly three times as many rows per message,
  and the "single row exceeds the outgoing message size limit" error is reached at a
  correspondingly larger PV count.
- **A sample status selector no longer loads an unbounded number of statuses at once.** The
  statuses are joined in windows that lengthen while few samples are labeled. A long sparsely
  labeled range followed by a densely labeled one could load the whole dense range in one
  window. A window is now limited to 400,000 matching statuses and is shortened until it fits.
  Results are unchanged.
- **A cancelled request stops.** The service checks for cancellation while reading, not only when
  it sends, so a client that gives up no longer keeps a worker busy to the end of its range.
- **`QueryHandler.queryV2SamplesInitialSliceSeconds` is removed**, with its environment variable
  `DP_QUERY_HANDLER_QUERY_V2_SAMPLES_INITIAL_SLICE_SECONDS`. There is no slice to size. A
  deployment that sets either can delete the setting; leaving it has no effect.
- **Two kinds of malformed stored bucket are now reported as an error on these two methods:** a
  bucket whose timestamps decrease, and a bucket whose recorded first time is later than its
  first sample. Ingestion cannot write either. Data written to
  the `buckets` collection by another tool could contain them, and a query that reaches such a
  bucket now fails with a message naming the PV where it previously returned the samples.
  `queryBuckets` and `queryBucketsStream` are not affected and can be used to inspect the bucket.

`queryTable` and tabular export are not changed by this.

---

## Empty `querySamplesStream` results honor flow control (Issue #324)

A `querySamplesStream` request with no samples in its range answers with one empty message. That
message was sent without the flow-control check every other streamed message gets, so a client
that had already cancelled was sent the message, the call was completed, and the request was
counted as `dp_outcome="empty"`.

The empty message now waits for the client like any other. If the client has cancelled or does not
become ready, nothing is sent, the call is not completed, and the request is counted as
`dp_outcome="abandoned"`. A client that is still reading sees no change. `queryBucketsStream` and
`queryDataStream` already behaved this way.

---

## An interrupted schema migration recovers by itself (Issue #292)

A service process killed while it was applying a schema migration (a liveness probe, a node drain,
an out-of-memory kill, a host reboot) used to leave the migration claim held forever. Every later
startup waited five minutes and failed, until an operator cleared the marker by hand.

The claim is now a lease. The migrating process writes a heartbeat to the marker every 10 seconds.
A starting process that sees no heartbeat for 60 seconds takes the migration over and resumes from
the recorded schema version. Three cases are deliberately not taken over:

- **A migration that failed.** Its claim is marked `migrationFailed` and held for an operator, as
  before. Other processes now refuse to start at once, with the stored failure message, instead of
  waiting five minutes first.
- **A migration whose operation is still running on the server.** MongoDB does not stop an
  operation when its client dies. A starting process waits for it to end before taking over, so an
  interrupted full scan of `buckets` is not joined by a second one.
- **A migration abandoned four times in a row at the same schema version.** Something is ending the
  migrating process each time, and an operator needs to find out what.

**Sharded deployments need one grant for this to work.** Through mongos, a user needs the `inprog`
privilege to list even its own running operations. Without it the service cannot make the second
check, refuses every takeover, and an abandoned claim still needs the manual clear. The role to
create is in the
[runbook](https://github.com/osprey-dcs/dp-service/blob/main/doc/runbooks/schema-migration.md#the-privilege-a-sharded-deployment-needs).
A standalone or replica set needs nothing. Every service start checks for the privilege and logs a
warning beginning "this service cannot take over an abandoned schema migration" when it is missing;
the service still starts.

Other things an operator will notice:

- The marker document has new fields while a migration runs (`claimToken`, `heartbeatSeq`,
  `migratingHeartbeat`, `takeoverCount`) and after one fails (`migrationFailed`,
  `migrationFailedVersion`, `migrationFailedMessage`). `migratingHeartbeat` is the one to read to
  see whether a migration is alive.
- The manual clear in the runbook now unsets all of these fields, and starts with a check for
  operations still running on the server. A marker cleared with the command from the 1.16.0
  runbook is still handled correctly by this build. Do not let a 1.16.0 process claim a migration
  after that older clear: it leaves the claim's token behind, and this build would take the live
  1.16.0 migrator's claim over.
- Clearing the claim of a migrating process that is alive now stops that process at its next write
  to the marker. Before, it carried on and recorded its versions regardless.
- A claim left by a 1.16.0 process has no heartbeat and is never taken over. It still needs the
  manual clear.
- Two new settings, `MongoClient.schemaMigrationHeartbeatIntervalSeconds` (10) and
  `MongoClient.schemaMigrationStaleAfterSeconds` (60), with environment overrides
  `DP_MONGO_SCHEMA_MIGRATION_HEARTBEAT_INTERVAL_SECONDS` and
  `DP_MONGO_SCHEMA_MIGRATION_STALE_AFTER_SECONDS`. They are validated at every startup.
- Migrations 2 and 3 (annotation tags and reference ids) no longer overwrite an annotation saved
  while they run. This could only happen to a migration running beside live services, which the
  upgrade procedure already rules out.

This does not by itself stop a probe from killing a pod during a long migration; the process that
takes over is subject to the same probe. No schema version change.

---

## Services bind their port before initializing, and serve gRPC health (Issue #293)

A service used to bind its gRPC port only after it had initialized, and initialization includes
the schema migrations. On a large archive that was hours with nothing listening, and a Kubernetes
probe killed the pod that was migrating.

Every service now binds its gRPC port at once and initializes in the background. Until
initialization has succeeded:

- the standard gRPC health service (`grpc.health.v1.Health`), which every service now serves,
  reports `NOT_SERVING`;
- every other call ends with gRPC status `UNAVAILABLE` and a description: `service is
  initializing`, or the schema migration version being applied, or that the service is waiting
  for a migration running in another process.

**Deploy this release before a release that changes the schema, not together with one.** It
changes no schema itself. Its protection of a long migration depends on the probes, the grant and
the upgrade procedure below being in place, and it is better to have seen them work on an
ordinary restart first.

### Action needed: Kubernetes probes

The health service registers three names. `""` and the service's full name (for example
`dp.service.query.DpQueryService`) are `NOT_SERVING` until the service has initialized. `liveness`
is `SERVING` from the moment the port is bound.

- **Liveness:** `tcpSocket` on the gRPC port, or a `grpc` probe with `service: liveness`.
- **Readiness:** a `grpc` probe with no service name.
- **Startup:** not needed. One that waits for `SERVING` kills the pod during a long migration.
- **A `grpc` liveness probe with no service name kills the pod during a migration.** A Kubernetes
  gRPC probe passes only on `SERVING`.

The probe YAML is in
[running.md](https://github.com/osprey-dcs/dp-service/blob/main/doc/running.md#kubernetes-probes).

### Action needed on a sharded deployment: the `inprog` privilege

The grant described under #292 above is a prerequisite here. Without it the probes still stop
Kubernetes from killing a migrating pod, but a migrating pod that dies for any other reason leaves
a claim to clear by hand. A new gauge, `dp.schema.migration.takeover.enabled`, is 0 on a service
that lacks the privilege, so it can be checked, and alerted on, before it matters.

### Upgrades that change the schema: stop every service first

Readiness does not order an upgrade. Under a `RollingUpdate` the old pod serves until the new one
is ready, which is after the migration; `strategy: Recreate` orders old before new within one
Deployment, not across the four services. The
[runbook](https://github.com/osprey-dcs/dp-service/blob/main/doc/runbooks/schema-migration.md#upgrading-to-a-release-that-changes-the-schema)
has the procedure: confirm the grant, scale every service to zero, deploy, watch, and do not
restart the migrating pod.

### Behavior changes

- **A service waiting for another process's migration no longer exits after five minutes.** It
  stays up, `NOT_SERVING`, for as long as the migration shows a sign of life: its heartbeat
  advancing, the schema version advancing, or an operation of an abandoned claim still running on
  the server. It gives up five minutes after the last such sign, with a message that begins "gave
  up waiting for the schema migration" where it used to say "timed out after 300s". A claim left
  by a 1.16.0 process, and a deployment that cannot check for running operations, still end the
  wait after five minutes.
- **A failed initialization still exits with status 1**, now after the port has been bound and
  released. Supervisors that restart on a non-zero exit need no change.
- **A `SIGTERM` during a migration stops the service and leaves the migration to be taken over**
  by the next process, once the interrupted operation has finished on the server. That uses one of
  the three takeovers allowed per schema version, so do not restart a migrating pod to hurry it.
  Before, the handler's shutdown could fail with a `NullPointerException` at this point.
- **A stopping service drains before its handler stops.** The request handler used to stop at the
  instant of a `SIGTERM`, beside the gRPC server; it now stops after the server has finished its
  calls (up to 30 seconds). One visible effect on the ingestion service: requests arriving on a
  stream that is already open are accepted and stored during that time, where they used to be
  rejected from the moment of the signal. On Kubernetes, set `terminationGracePeriodSeconds`
  above the default of 30 so that the handler's own drain, which follows, is not cut off.
- **Clients see `UNAVAILABLE` with a description** from a service that is starting, where they saw
  a refused connection, which gRPC also reports as `UNAVAILABLE`. Retry handling is unaffected.

### New metrics

`dp.service.ready`, `dp.service.init.elapsed`, `dp.schema.migration.active` and
`dp.schema.migration.takeover.enabled`, all by `dp.service`; see
[metrics.md](https://github.com/osprey-dcs/dp-service/blob/main/doc/metrics.md#startup-and-schema-migration-metrics-all-services).
Calls refused during initialization appear in gRPC's own metrics with `grpc_status="UNAVAILABLE"`.

No new configuration, no dp-grpc change, no schema version change.

---

## A serving service leaves when the schema is being migrated (Issue #331)

**The rule is unchanged, and this section repeats it: stop every service, of every build, before
an upgrade that changes the schema, and start only the new build.** What follows is a safety net
for when that was not done. It narrows the window in which an old process writes during a
migration; it does not close it.

A service checked the database's schema version only when it started. One already serving when
another process began a migration went on reading and writing through the whole migration, and
under a Kubernetes `RollingUpdate` that is the normal case: the old pod serves until the new one is
ready, which is after the migration.

Every service that uses MongoDB now reads the schema version marker every five seconds while it
serves. When it sees a migration claim, a migration started and not completed, a schema version
other than its own, or no marker, it **leaves service**: it reports `NOT_SERVING`, cancels every
open call (ingestion streams included), drains its request handler, and **exits with status 4**.
Restarted, it waits `NOT_SERVING` for the migration, serves again if the schema is still its own,
and otherwise refuses with status 1. The migrating process waits one minute after it claims,
before it changes any data, so that the running services have left first. Details are in the
[runbook](https://github.com/osprey-dcs/dp-service/blob/main/doc/runbooks/schema-migration.md#what-a-running-service-does-when-a-migration-starts).

**Protection begins one upgrade after this release.** The watch must be in the build being
upgraded *from*. Upgrading to this release from 1.16.0 or an earlier build is not protected by it,
and neither is a schema-changing migration released together with it: stop every service for that
upgrade.

### Fixes

- **An older build no longer takes over, and releases, a newer build's abandoned migration.** The
  takeover described under #292 above did not look at whose migration it was taking over. A
  service of an older build waiting on a newer build's migration that had died partway took the
  claim over, found nothing of its own to apply, released it, and served data partly migrated to
  the newer schema. A claim now records its holder's target schema version
  (`claimTargetVersion`), and no service takes over or releases a claim aimed past its own version.
- **A service starting at the current schema version now waits on a migration claim**, where it
  used to read the version as current and serve beside a newer build's migration.
- **A stopping service no longer loses the request it had queued.** A request waiting in a
  handler's queue when it stopped was abandoned. For the ingestion service that is a request it
  had already acknowledged. The handler now runs what is queued before it stops, and a stop cancels
  calls still open after its 30-second wait, so that the queue stops filling. A request still being
  handled ten seconds into the drain is still interrupted, and one in flight on a call that is
  cancelled is still lost.
- **A `SIGTERM` no longer closes the metrics endpoint before the service has drained.** The
  OpenTelemetry SDK's own shutdown hook closed it as soon as the signal arrived, so the
  measurements the draining requests recorded were lost, and the endpoint stopped answering
  while the process was still at work. It now closes once the drain is done, just before the
  process exits.

### Behavior changes

- **During a rolling update or a one-service upgrade across a schema change, the old build is out
  of service for the whole migration**, which on a large archive is hours. Before, it went on
  serving, unsafely, until it was replaced, and the upgrade looked as if it had no downtime. Plan
  such an upgrade as an outage.
- **The previous build can no longer be started once a migration has begun changing data.** The
  marker records the migration being applied (`applyingVersion`), and the manual clear does not
  remove it; a build below that version refuses to start, where before it served data partway into
  the newer schema. The ways forward are to fix forward, to restore a backup, or, where the
  migration's own note says the previous build may serve its partial state, to remove the field by
  hand; every service stopped first in each case. A migration that failed during the one-minute
  quiet period after an ordinary claim changed nothing and rolls back as before; after a takeover
  there is no quiet period. See
  [Rolling back](https://github.com/osprey-dcs/dp-service/blob/main/doc/runbooks/schema-migration.md#rolling-back).
- **A stop cancels calls still open after 30 seconds**, where it used to leave them open while the
  handler stopped. An ingestion producer sees its stream end with `CANCELLED`. A request the
  service persisted and whose acknowledgement the producer did not receive fails with a duplicate
  key if the producer resends it after the restart.
- **Set `terminationGracePeriodSeconds: 90`**, up from the 60 suggested under #293: with a call
  open, a stop now takes up to about 56 seconds. The arithmetic is in
  [running.md](https://github.com/osprey-dcs/dp-service/blob/main/doc/running.md#kubernetes-probes).
- **A service with `MongoClient.runSchemaMigrationsOnStartup` disabled** waits on a claim at its
  own schema version rather than refusing it as "requires migration", and never takes it over; a
  dead holder's claim then needs the manual clear, which now also unsets `claimTargetVersion`.
- **New exit status 4**, and a leave interrupted by a `SIGTERM` exits with the signal's 143. See
  [running.md](https://github.com/osprey-dcs/dp-service/blob/main/doc/running.md#exit-statuses).

### New metric

`dp.schema.watch.read.age` (`dp_schema_watch_read_age_seconds`), by `dp.service`: seconds since a
serving process last read the schema version marker. Alert when it exceeds a minute; see
[metrics.md](https://github.com/osprey-dcs/dp-service/blob/main/doc/metrics.md#startup-and-schema-migration-metrics-all-services).

No new configuration, no dp-grpc change, no schema version change.

---

## A request that fails inside the service is answered with a status (Issue #320)

When an unexpected exception escaped the code handling a request, the service logged it and sent
the caller nothing. The call stayed open until the client's own timeout, 60 seconds in the Java
client and for ever in a client that set none, and the caller then learned only that it had timed
out. Several such cases were fixed one at a time in earlier releases. This release closes the
whole class: the call is ended at once with the gRPC status `INTERNAL`, whose description names
what failed, for example:

```
INTERNAL: internal error in GetDataSetJob: java.lang.IllegalStateException: ...
```

This applies to every method of every service.

**For a client, this status is new on these methods.** Until now every failure a service reported
arrived as an OK response carrying an `ExceptionalResult`, and that is still how every failure
the service classifies is reported: a rejected request, a not-found, a database error. `INTERNAL`
is what a client gets when the service did not classify the failure. A client that reads only the
response payload should also handle a status error; every gRPC client library surfaces one (an
exception from a blocking stub, `onError` on a stream observer). `INTERNAL` is not a status to
retry automatically: the same request is likely to fail the same way, and it is worth a report
with the description and the service log.

During shutdown, a request that was accepted but could not be queued is ended with `UNAVAILABLE`
and "service is shutting down". It was not attempted and can be retried.

**`subscribeDataEvent` now ends on an internal failure where it used to continue.** An unexpected
exception while handling one message of a subscription dropped that message and the subscription
went on, with event data missing and nothing to show it. The subscription now ends with
`INTERNAL`. Resubscribe.

Related fixes in the same change:

- A `queryDataBidiStream` call that fails this way closes its database cursor. It was left open
  until the client cancelled.
- A `subscribeDataEvent` request whose internal subscription to the ingestion service fails
  outright (the ingestion service is still starting, for example) is rejected at once. It held a
  worker for a minute.
- A `subscribeDataEvent` request that the ingestion service rejects (a PV that is not in the
  archive, for example) is answered once, with the reject. It was usually followed by a second
  message, an error with the same text.
- A `subscribeData` or `subscribeDataEvent` request that fails while being set up no longer
  leaves its subscription registered.

**For an operator**, these failures were visible only as a log line and are now counted by gRPC's
own server metrics under `grpc_status="INTERNAL"`, per method. [metrics.md](https://github.com/osprey-dcs/dp-service/blob/main/doc/metrics.md#handler-metrics-all-services)
has the query. The log line for the failure is `<Job> threw out of execute()`, followed by one
saying what the caller was sent; the old wording, "job dropped without dispatching", is gone, so
update any log alert that matched it.

No configuration, schema, or API definition changes.

---

## The query response size setting takes effect (Issue #322)

The query service limits the size of each response message it sends. The documented setting for
that limit, `DP_QUERY_HANDLER_OUTGOING_MESSAGE_SIZE_LIMIT_BYTES`
(`QueryHandler.outgoingMessageSizeLimitBytes`), has never been read. Since it was added, the query
service has taken the limit from `DP_GRPC_SERVER_INCOMING_MESSAGE_SIZE_LIMIT_BYTES`, the size of
message a server accepts. The query service now reads its own setting. Both defaults are
4,096,000 bytes, so a deployment that sets neither variable sees no change.

**This changes behavior for a deployment that sets either variable:**

| The deployment sets | Before | Now |
|---|---|---|
| `DP_QUERY_HANDLER_OUTGOING_MESSAGE_SIZE_LIMIT_BYTES` | Ignored | Limits query response messages |
| `DP_GRPC_SERVER_INCOMING_MESSAGE_SIZE_LIMIT_BYTES` | Also set the query response limit | Limits incoming messages only |

There is no fallback from one setting to the other.

- **If you raised the incoming limit** to ingest large data frames, query responses return to
  4,096,000 bytes unless you also set the outgoing limit. To keep the behavior you have now, set
  the outgoing limit to the value the incoming limit has. Without that:
  - **`queryTable` fails for any result larger than the outgoing limit**, with the error "result
    exceeds gRPC message size limit". The limit applies to the whole table, which is returned in
    one message and cannot be paged, so this needs no unusual data: a table between 4,096,000
    bytes and your incoming limit succeeded before and is an error now. The remedy other than
    raising the limit is a narrower request (fewer PVs or a shorter time range).
  - A stored bucket larger than the outgoing limit cannot be returned by `queryData`,
    `queryDataStream`, `queryDataBidiStream`, `queryBuckets` or `queryBucketsStream`: the request
    gets an error response saying the bucket exceeds the message size limit.
  - `querySamples` and `querySamplesStream` report an error for a single row (one timestamp across
    every requested PV) larger than the outgoing limit. That takes a very wide request or very
    large values.
  - The paged and streaming methods otherwise return the same data in smaller messages, so a
    query takes more pages or stream messages than it did.
- **If you set the outgoing limit**, it now applies. Check that every client can receive a
  message of that size: a gRPC client's default inbound limit is 4 MiB (4,194,304 bytes), and a
  client sent a larger message fails the call with `RESOURCE_EXHAUSTED`.

---

## Cutting the release

When the version is known and the release is being cut:

1. **`git mv doc/release-notes/NEXT.md doc/release-notes/rel-<version>.md`.** The filename must
   match the tag exactly; `release.yml` fails the run before the build if it does not.
2. **Retitle** the H1 to `# dp-service <version> Release Notes` and replace this file's preamble
   with a "Changes since rel-<previous>" summary, naming the dp-grpc release it builds against —
   written now, when the full contents of the release are actually known.
3. **Add the "Upgrading from &lt;previous&gt;" section** as the first section after Contents,
   folding in the per-ticket upgrade items above. Call out silent behavior changes separately from
   compile errors, per CLAUDE.md — a change that alters results without raising an error is the
   one a reader most needs up front.
4. **Repoint `blob/main/...` links to `blob/rel-<version>/...`.** This file is published as the
   release body via `body_path`, and relative links do not survive that lift — they resolve against
   the repo root, not `doc/release-notes/`, and 404. Links here are already absolute for that
   reason, but one pinned to `main` drifts as the repo moves on; pinned to the tag it keeps
   describing the content this release actually shipped. Fill in every `rel-<version>` in the
   verify commands and the image tag the same way. **You do not have to find them by reading:**
   `python3 .github/scripts/check-release-notes.py` lists every link still on `main` (or on another
   tag), every leftover `rel-<version>` or `<previous>`, and every `--certificate-identity` or
   `ghcr.io/osprey-dcs/dp-service:` image tag that does not name this release, with line numbers.
   It flags this checklist's own placeholders too, until step 5 deletes it. CI runs it on the cut
   PR, and `release.yml` runs it again on the tagged file.
5. **Delete this "Cutting the release" section** and update Contents.
6. **Add the row to `README.md`'s `## Release Notes` table**, newest first, with a one-line
   summary and **Breaking.** if it is.
7. **Decide whether the release is breaking** and say so in the opening if it is. Note that #221
   renames published release assets: that breaks scripted downloads even in a release with no API
   change at all.
8. **Merge the notes before pushing the tag.** `release.yml` reads them from the tagged commit.
   Push tags in dependency order — dp-grpc first, since a dp-service release builds strictly
   against dp-grpc's matching `rel-<version>` tag.
   **Then check both release workflows.** `release.yml` (jar) and `release-image.yml` (image) each
   run the full `verify` independently, so a flaky integration test can fail one while the other
   publishes. Re-run the failed jobs (the `test-reports` artifact shows what failed); do not
   retag. A `release.yml` error "Could not query … for tag" is a network failure, not a missing
   dp-grpc tag — re-run it.
9. **Start a fresh `NEXT.md`** for the following cycle.
