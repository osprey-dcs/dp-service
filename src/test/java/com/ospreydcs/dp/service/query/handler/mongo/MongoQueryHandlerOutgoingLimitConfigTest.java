package com.ospreydcs.dp.service.query.handler.mongo;

import com.ospreydcs.dp.service.common.config.ConfigurationManager;
import org.junit.After;
import org.junit.Test;

import java.util.Properties;

import static org.junit.Assert.assertEquals;

/**
 * Pins which configuration key sets the query response byte budget (issue #322).
 *
 * From #104 until #322 {@link MongoQueryHandler#getOutgoingMessageSizeLimitBytes()} read
 * GrpcServer.incomingMessageSizeLimitBytes, so the documented QueryHandler key did nothing and
 * raising the incoming limit raised every query response with it. Both keys default to the same
 * value, which is why no other test could see it: each case here gives the two keys different
 * values.
 */
public class MongoQueryHandlerOutgoingLimitConfigTest {

    private static final String PROPERTY_INCOMING = "dp.GrpcServer.incomingMessageSizeLimitBytes";
    private static final String PROPERTY_OUTGOING = "dp.QueryHandler.outgoingMessageSizeLimitBytes";
    private static final int DEFAULT_LIMIT = 4_096_000;

    /**
     * Installs a configuration manager built from the test application.yml plus the given
     * property overrides, the route a -D option takes.
     */
    private static class TestConfigurationManager extends ConfigurationManager {

        static void install(Properties overrides) {
            final TestConfigurationManager manager = new TestConfigurationManager();
            manager.initialize(null, overrides);
            instance = manager;
        }

        static void reset() {
            // the next getInstance() builds the ordinary singleton again
            instance = null;
        }
    }

    @After
    public void tearDown() {
        TestConfigurationManager.reset();
    }

    @Test
    public void testOutgoingLimitIsReadFromTheQueryHandlerKey() {
        final Properties overrides = new Properties();
        overrides.setProperty(PROPERTY_OUTGOING, "1234567");
        TestConfigurationManager.install(overrides);

        assertEquals(1_234_567, MongoQueryHandler.getOutgoingMessageSizeLimitBytes());
    }

    @Test
    public void testIncomingLimitDoesNotSetTheOutgoingLimit() {
        final Properties overrides = new Properties();
        overrides.setProperty(PROPERTY_INCOMING, "8192000");
        TestConfigurationManager.install(overrides);

        assertEquals(DEFAULT_LIMIT, MongoQueryHandler.getOutgoingMessageSizeLimitBytes());
    }

    @Test
    public void testEachKeySetsItsOwnLimit() {
        final Properties overrides = new Properties();
        overrides.setProperty(PROPERTY_INCOMING, "8192000");
        overrides.setProperty(PROPERTY_OUTGOING, "2048000");
        TestConfigurationManager.install(overrides);

        assertEquals(2_048_000, MongoQueryHandler.getOutgoingMessageSizeLimitBytes());
    }
}
