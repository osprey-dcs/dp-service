package com.ospreydcs.dp.service.common.mongo.migration;

import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.ospreydcs.dp.service.common.exception.DpException;
import com.ospreydcs.dp.service.common.mongo.MongoTestClient;
import org.bson.Document;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Covers the marker document, and in particular the claim protocol that elects exactly one process
 * to migrate. The documented deployment starts three service processes against one database, so a
 * claim that could be held twice would allow two concurrent migrations.
 */
public class SchemaVersionMarkerTest {

    // the schema version these claims migrate to (#331); above every version the tests record
    private static final int CLAIM_TARGET = 5;

    private MarkerTestClient testClient;
    private MongoDatabase database;
    private MongoCollection<Document> markerCollection;

    private static class MarkerTestClient extends MongoTestClient {
        MongoDatabase database() {
            return mongoDatabase;
        }
    }

    @Before
    public void setUp() {
        testClient = new MarkerTestClient();
        testClient.init();
        database = testClient.database();
        markerCollection = SchemaVersionMarker.collection(database);
        markerCollection.deleteMany(new Document());
    }

    @After
    public void tearDown() {
        markerCollection.deleteMany(new Document());
        testClient.fini();
    }

    @Test
    public void testAbsentMarkerIsReportedAsAbsentNotAsAVersion() throws DpException {

        final SchemaVersionMarker.MarkerState state = SchemaVersionMarker.read(database);

        assertFalse(
                "an absent marker must be distinguishable from a marker at version 0; the caller "
                        + "decides between fresh install and legacy database and cannot do so if "
                        + "absence is reported as a version",
                state.present());
    }

    @Test
    public void testStampFreshCreatesMarkerAndSecondCallIsRefused() throws DpException {

        assertTrue(SchemaVersionMarker.stampFresh(database, 3));

        final SchemaVersionMarker.MarkerState state = SchemaVersionMarker.read(database);
        assertTrue(state.present());
        assertEquals(3, state.version());
        assertFalse(state.migrating());

        assertFalse(
                "a second stamp must not overwrite an existing marker; a concurrent process may "
                        + "have written the authoritative one",
                SchemaVersionMarker.stampFresh(database, 99));
        assertEquals(3, SchemaVersionMarker.read(database).version());
        assertEquals(1, markerCollection.countDocuments());
    }

    @Test
    public void testClaimSucceedsOnceAndIsRefusedToASecondCaller() throws DpException {

        SchemaVersionMarker.createUnmanagedMarker(database);

        assertNotNull(
                SchemaVersionMarker.claimForMigration(
                        database, SchemaVersionMarker.VERSION_UNMANAGED, CLAIM_TARGET, "first-process"));
        assertNull(
                "exactly one process may hold the claim, or two migrations run concurrently",
                SchemaVersionMarker.claimForMigration(
                        database, SchemaVersionMarker.VERSION_UNMANAGED, CLAIM_TARGET, "second-process"));

        final SchemaVersionMarker.MarkerState state = SchemaVersionMarker.read(database);
        assertTrue(state.migrating());
        assertEquals("first-process", state.migratingHost());
        assertNotNull(
                "migratingSince lets an operator tell a stuck migration from a slow one",
                state.migratingSince());
    }

    @Test
    public void testClaimIsRefusedWhenTheObservedVersionIsStale() throws DpException {

        SchemaVersionMarker.stampFresh(database, 2);

        assertNull(
                "a claim built on a version another process has already advanced past must fail, "
                        + "or the claimant would re-run migrations already applied",
                SchemaVersionMarker.claimForMigration(database, 1, CLAIM_TARGET, "stale-process"));
    }

    @Test
    public void testReleaseClearsTheClaimAndAllowsAnother() throws DpException {

        SchemaVersionMarker.createUnmanagedMarker(database);
        final SchemaVersionMarker.Claim claim = SchemaVersionMarker.claimForMigration(
                database, SchemaVersionMarker.VERSION_UNMANAGED, CLAIM_TARGET, "first-process");
        assertNotNull(claim);

        SchemaVersionMarker.releaseClaim(database, claim);

        final SchemaVersionMarker.MarkerState state = SchemaVersionMarker.read(database);
        assertFalse(state.migrating());

        assertNotNull(SchemaVersionMarker.claimForMigration(
                database, SchemaVersionMarker.VERSION_UNMANAGED, CLAIM_TARGET, "second-process"));
    }

    @Test
    public void testRecordAppliedAdvancesVersionAndAppendsToAuditList() throws DpException {

        SchemaVersionMarker.createUnmanagedMarker(database);

        final SchemaVersionMarker.Claim claim = SchemaVersionMarker.claimForMigration(
                database, SchemaVersionMarker.VERSION_UNMANAGED, CLAIM_TARGET, "host");
        SchemaVersionMarker.recordApplied(database, claim, 1, "first change");
        SchemaVersionMarker.recordApplied(database, claim, 2, "second change");

        assertEquals(2, SchemaVersionMarker.read(database).version());
        assertEquals(
                List.of(1, 2), SchemaVersionMarker.readAppliedVersions(database));
    }

    @Test
    public void testRecordAppliedFailsWhenTheMarkerHasVanished() {

        // A filtered update that matches nothing writes nothing. Without a matchedCount check the
        // version advance is silently lost: the migration has been applied to the data, but the
        // runner carries on and reports success, and the next startup re-runs from a stale version.
        // The data change is real, so this must be reported rather than absorbed.
        try {
            SchemaVersionMarker.recordApplied(
                    database, new SchemaVersionMarker.Claim("no-such-token", 0), 1,
                    "change against a missing marker");
            fail("expected recording against an absent marker to fail");
        } catch (DpException ex) {
            assertTrue(
                    "message should tell the operator the applied migration went unrecorded: "
                            + ex.getMessage(),
                    ex.getMessage().contains("could not be recorded"));
        }
    }

    @Test
    public void testReleaseClaimFailsWhenTheMarkerHasVanished() throws DpException {

        SchemaVersionMarker.createUnmanagedMarker(database);
        final SchemaVersionMarker.Claim claim =
                SchemaVersionMarker.claimForMigration(database, 0, CLAIM_TARGET, "host");
        assertNotNull(claim);
        markerCollection.deleteMany(new Document());

        // Releasing a claim on a marker that no longer exists must not report success: the
        // authoritative state is gone, so every other starting process is polling for something
        // that will never appear.
        try {
            SchemaVersionMarker.releaseClaim(database, claim);
            fail("expected releasing a claim against an absent marker to fail");
        } catch (DpException ex) {
            assertTrue(
                    "message should say the claim could not be released: " + ex.getMessage(),
                    ex.getMessage().contains("could not be released"));
        }
    }

    @Test
    public void testCorruptMarkerIsAnErrorRatherThanAnAssumedVersion() {

        markerCollection.insertOne(
                new Document("_id", SchemaVersionMarker.MARKER_ID).append("somethingElse", 1));

        try {
            SchemaVersionMarker.read(database);
            fail("a marker with no version field must not be read as any particular version");
        } catch (DpException ex) {
            assertTrue(ex.getMessage().contains("corrupt"));
        }
    }
}
