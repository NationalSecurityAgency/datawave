package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.ZOOKEEPER_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class QueryCountsCacheTest {

    private TestingServer server;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (server != null) {
            server.close();
        }
    }

    /**
     * Verify that when a {@link QueryCountsCache} is first initialized, it will return 0 for any mappings not present.
     */
    @Test
    void testInitialCounts() throws InterruptedException {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            assertThat(cache.getTotalUserQueries("cn=user")).isEqualTo(0);
            assertThat(cache.getTotalUserQueries("cn=user", "ShardQueryLogic")).isEqualTo(0);
            assertThat(cache.getTotalSystemQueries("SYSTEM-01")).isEqualTo(0);
            assertThat(cache.getTotalSystemQueries("SYSTEM-01", "ShardQueryLogic")).isEqualTo(0);
        }
    }

    /**
     * Verify that as queries are created and updated for users, the underlying caches are updated and reflected in the results of
     * {@link QueryCountsCache#getTotalUserQueries(String)}.
     */
    @Test
    void testGetTotalUserQueries() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);

            // Verify that the total query count for an untracked user is 0.
            assertThat(cache.getTotalUserQueries("cn=user")).isEqualTo(0);

            // Track four queries for the user with a mix of systems and query logics.
            QueryHeartbeat heartbeat1 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat2 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "TLDQueryLogic");
            // Queries on SYSTEM-03 do not count against the user limit, and should not be reflected in the user counts.
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "TLDQueryLogic");

            // Track 2 queries for another user.
            QueryHeartbeat heartbeat3 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat4 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-02", "EventQueryLogic");
            // Queries on SYSTEM-03 do not count against the user limit, and should not be reflected in the user counts.
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-03", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-03", "EventQueryLogic");

            // Wait until the paths are created and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the total query counts.
                assertThat(cache.getTotalUserQueries("cn=user")).isEqualTo(4);
                assertThat(cache.getTotalUserQueries("cn=other user")).isEqualTo(2);
            });

            // Stop tracking some queries via stopping the heartbeats.
            heartbeat1.stop();
            heartbeat2.stop();

            heartbeat3.stop();
            heartbeat4.stop();

            // Wait until the paths are deleted and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the updated total query counts.
                assertThat(cache.getTotalUserQueries("cn=user")).isEqualTo(2);
                assertThat(cache.getTotalUserQueries("cn=other user")).isEqualTo(0);
            });
        }
    }

    /**
     * Verify that as queries are created and updated for users, the underlying caches are updated and reflected in the results of
     * {@link QueryCountsCache#getTotalUserQueries(String, String)}.
     */
    @Test
    void testGetTotalUserQueriesWithQueryLogic() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);

            // Verify that the total query count for an untracked user is 0.
            assertThat(cache.getTotalUserQueries("cn=user", "ShardQueryLogic")).isEqualTo(0);

            // Track queries for a user with a mix of systems and query logics.
            QueryHeartbeat heartbeat1 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat2 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat3 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat4 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "ShardQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "ShardQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "TLDQueryLogic");
            // Queries on SYSTEM-03 do not count against the user limit, and should not be reflected in the user counts.
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "TLDQueryLogic");

            // Track queries for another user.
            QueryHeartbeat heartbeat5 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat6 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat7 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-02", "EventQueryLogic");
            // Queries on SYSTEM-03 do not count against the user limit, and should not be reflected in the user counts.
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "EventQueryLogic");

            // Wait until the paths are created and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the total query counts.
                assertThat(cache.getTotalUserQueries("cn=user", "ShardQueryLogic")).isEqualTo(5);
                assertThat(cache.getTotalUserQueries("cn=user", "EventQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalUserQueries("cn=user", "TLDQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalUserQueries("cn=other user", "ShardQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalUserQueries("cn=other user", "EventQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalUserQueries("cn=other user", "TLDQueryLogic")).isEqualTo(0);
            });

            // Stop tracking some queries via stopping the heartbeats.
            heartbeat1.stop();
            heartbeat2.stop();
            heartbeat3.stop();
            heartbeat4.stop();
            heartbeat5.stop();
            heartbeat6.stop();
            heartbeat7.stop();

            // Wait until the paths are deleted and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the updated total query counts.
                assertThat(cache.getTotalUserQueries("cn=user", "ShardQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalUserQueries("cn=user", "EventQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalUserQueries("cn=user", "TLDQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalUserQueries("cn=other user", "ShardQueryLogic")).isEqualTo(0);
                assertThat(cache.getTotalUserQueries("cn=other user", "EventQueryLogic")).isEqualTo(0);
                assertThat(cache.getTotalUserQueries("cn=other user", "TLDQueryLogic")).isEqualTo(0);
            });
        }
    }

    /**
     * Verify that as queries are created and updated for systems, the underlying caches are updated and reflected in the results of
     * {@link QueryCountsCache#getTotalSystemQueries(String)}.
     */
    @Test
    void testGetTotalSystemQueries() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);

            // Verify that the total query count for an untracked system is 0.
            assertThat(cache.getTotalSystemQueries("SYSTEM-01")).isEqualTo(0);

            // Track four queries for a system with a mix of users and query logics.
            QueryHeartbeat heartbeat1 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat2 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "TLDQueryLogic");

            // Track 2 queries for another system with a mix of users and query logics.
            QueryHeartbeat heartbeat3 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "ShardQueryLogic");
            QueryHeartbeat heartbeat4 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-02", "EventQueryLogic");

            // Queries on SYSTEM-03 do not count against the user limits, but they should still be reflected in the system counts.
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-03", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-03", "EventQueryLogic");

            // Wait until the paths are created and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the total query counts.
                assertThat(cache.getTotalSystemQueries("SYSTEM-01")).isEqualTo(4);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-03")).isEqualTo(3);
            });

            // Stop tracking some queries via stopping the heartbeats.
            heartbeat1.stop();
            heartbeat2.stop();

            heartbeat3.stop();
            heartbeat4.stop();

            // Wait until the paths are deleted and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the updated total query counts.
                assertThat(cache.getTotalSystemQueries("SYSTEM-01")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02")).isEqualTo(0);
                assertThat(cache.getTotalSystemQueries("SYSTEM-03")).isEqualTo(3);
            });
        }
    }

    /**
     * Verify that as queries are created and updated for systems, the underlying caches are updated and reflected in the results of
     * {@link QueryCountsCache#getTotalSystemQueries(String, String)}.
     */
    @Test
    void testGetTotalSystemQueriesWithQueryLogic() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);

            // Verify that the total query count for an untracked system is 0.
            assertThat(cache.getTotalSystemQueries("cn=user", "ShardQueryLogic")).isEqualTo(0);

            // Track queries for a system with a mix of users and query logics.
            QueryHeartbeat heartbeat1 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat2 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat3 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            QueryHeartbeat heartbeat4 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "ShardQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-01", "ShardQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "TLDQueryLogic");

            // Track queries for another system.
            QueryHeartbeat heartbeat5 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "ShardQueryLogic");
            QueryHeartbeat heartbeat6 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-02", "ShardQueryLogic");
            QueryHeartbeat heartbeat7 = tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-02", "EventQueryLogic");

            // Queries on SYSTEM-03 do not count against the user limits, but they should still be reflected in the system counts.
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SYSTEM-03", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-03", "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=other user", "SYSTEM-03", "EventQueryLogic");

            // Wait until the paths are created and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the total query counts.
                assertThat(cache.getTotalSystemQueries("SYSTEM-01", "ShardQueryLogic")).isEqualTo(5);
                assertThat(cache.getTotalSystemQueries("SYSTEM-01", "EventQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-01", "TLDQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02", "ShardQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02", "EventQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02", "TLDQueryLogic")).isEqualTo(0);
                assertThat(cache.getTotalSystemQueries("SYSTEM-03", "TLDQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-03", "EventQueryLogic")).isEqualTo(1);
            });

            // Stop tracking some queries via stopping the heartbeats.
            heartbeat1.stop();
            heartbeat2.stop();
            heartbeat3.stop();
            heartbeat4.stop();
            heartbeat5.stop();
            heartbeat6.stop();
            heartbeat7.stop();

            // Wait until the paths are deleted and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Verify the updated total query counts.
                assertThat(cache.getTotalSystemQueries("SYSTEM-01", "ShardQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-01", "EventQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalSystemQueries("SYSTEM-01", "TLDQueryLogic")).isEqualTo(1);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02", "ShardQueryLogic")).isEqualTo(0);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02", "EventQueryLogic")).isEqualTo(0);
                assertThat(cache.getTotalSystemQueries("SYSTEM-02", "TLDQueryLogic")).isEqualTo(0);
                assertThat(cache.getTotalSystemQueries("SYSTEM-03", "TLDQueryLogic")).isEqualTo(2);
                assertThat(cache.getTotalSystemQueries("SYSTEM-03", "EventQueryLogic")).isEqualTo(1);
            });
        }
    }

    /**
     * Verify that a query applied locally is counted immediately, and that the later create event for its node does not count it again.
     */
    @Test
    void testApplyLocalCreate() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Apply the query locally before its node is created, so that its create event cannot be handled first.
            String queryId = UUID.randomUUID().toString();
            cache.applyLocalCreate(queryId, "cn=user", "SYSTEM-01", "ShardQueryLogic");
            assertCounts(cache, 1);

            // Create the node. Once its create event is handled, the query is no longer unconfirmed, and is still counted once.
            QueryHeartbeat heartbeat = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS).trackQuery(queryId, "cn=user", "SYSTEM-01", "ShardQueryLogic");
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> getUnconfirmedCreates(cache).isEmpty());
            assertCounts(cache, 1);

            // Deleting the node stops counting the query.
            heartbeat.stop();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> cache.getTotalSystemQueries("SYSTEM-01") == 0);
            assertCounts(cache, 0);
        }
    }

    /**
     * Verify that a query applied locally is still counted after a rebuild, even if the backing Zookeeper cache does not reflect it yet.
     */
    @Test
    void testRebuildRetainsUnconfirmedLocalCreate() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Apply a query locally without creating its node, and trigger a rebuild.
            cache.applyLocalCreate(UUID.randomUUID().toString(), "cn=user", "SYSTEM-01", "ShardQueryLogic");
            cache.setSystemLimitProvider(getLimitProvider());

            assertThat(cache.isHealthy()).isTrue();
            assertCounts(cache, 1);
        }
    }

    /**
     * Verify that a query deleted locally stops counting immediately, including across rebuilds and late create events, until its delete event is handled.
     */
    @Test
    void testApplyLocalDelete() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Create a query node, and wait for its create event to be handled.
            String queryId = UUID.randomUUID().toString();
            QueryHeartbeat heartbeat = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS).trackQuery(queryId, "cn=user", "SYSTEM-01", "ShardQueryLogic");
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> cache.getTotalSystemQueries("SYSTEM-01") == 1);

            // Apply the delete locally while the node still exists.
            cache.applyLocalDelete(queryId);
            assertCounts(cache, 0);

            // A rebuild does not count the query, even though the backing Zookeeper cache still reflects its node, and keeps waiting for its delete event.
            cache.setSystemLimitProvider(getLimitProvider());
            assertCounts(cache, 0);
            assertThat(getUnconfirmedDeletes(cache)).containsExactly(ActiveQueryTracker.getQueryIdPath(queryId));

            // Applying the delete locally again has no effect.
            cache.applyLocalDelete(queryId);
            assertCounts(cache, 0);

            // Delete the node. Once its delete event is handled, the query is no longer unconfirmed.
            heartbeat.stop();
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> getUnconfirmedDeletes(cache).isEmpty());
            assertCounts(cache, 0);
        }
    }

    /**
     * Verify that a rebuild from a backing Zookeeper cache that reflects Zookeeper stops waiting for the delete event of a query stopped locally whose node is
     * not present, since that event will never arrive.
     */
    @Test
    void testRebuildPrunesUnconfirmedDeleteWithoutNode() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Start and stop a query locally without its node ever being present, as if its delete event had been missed.
            String queryId = UUID.randomUUID().toString();
            cache.applyLocalCreate(queryId, "cn=user", "SYSTEM-01", "ShardQueryLogic");
            cache.applyLocalDelete(queryId);
            assertThat(getUnconfirmedDeletes(cache)).containsExactly(ActiveQueryTracker.getQueryIdPath(queryId));

            cache.setSystemLimitProvider(getLimitProvider());

            assertThat(getUnconfirmedDeletes(cache)).isEmpty();
            assertCounts(cache, 0);
            assertThat(cache.isHealthy()).isTrue();
        }
    }

    /**
     * Verify that a rebuild while the connection is interrupted keeps waiting for the delete event of a query stopped locally whose node is not present, since
     * the backing Zookeeper cache may not reflect Zookeeper.
     */
    @Test
    void testRebuildWhileInterruptedKeepsUnconfirmedDelete() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            String queryId = UUID.randomUUID().toString();
            cache.applyLocalCreate(queryId, "cn=user", "SYSTEM-01", "ShardQueryLogic");
            cache.applyLocalDelete(queryId);

            // Simulate a suspended connection, then rebuild.
            ConnectionStateListener listener = (ConnectionStateListener) ReflectionTestUtils.getField(cache, "connectionStateListener");
            listener.stateChanged(client, ConnectionState.SUSPENDED);
            cache.setSystemLimitProvider(getLimitProvider());

            assertThat(getUnconfirmedDeletes(cache)).containsExactly(ActiveQueryTracker.getQueryIdPath(queryId));
            assertCounts(cache, 0);
            assertThat(cache.isHealthy()).isFalse();
        }
    }

    /**
     * Verify that deleting a query locally that was never counted has no effect.
     */
    @Test
    void testApplyLocalDeleteForUncountedQuery() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryCountsCache cache = new QueryCountsCache(client, getLimitProvider());
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            cache.applyLocalDelete(UUID.randomUUID().toString());

            assertCounts(cache, 0);
            assertThat(getUnconfirmedDeletes(cache)).isEmpty();
        }
    }

    private void assertCounts(QueryCountsCache cache, int expected) {
        assertThat(cache.getTotalUserQueries("cn=user")).isEqualTo(expected);
        assertThat(cache.getTotalUserQueries("cn=user", "ShardQueryLogic")).isEqualTo(expected);
        assertThat(cache.getTotalSystemQueries("SYSTEM-01")).isEqualTo(expected);
        assertThat(cache.getTotalSystemQueries("SYSTEM-01", "ShardQueryLogic")).isEqualTo(expected);
    }

    @SuppressWarnings("unchecked")
    private Map<String,?> getUnconfirmedCreates(QueryCountsCache cache) {
        return (Map<String,?>) ReflectionTestUtils.getField(cache, "unconfirmedCreates");
    }

    @SuppressWarnings("unchecked")
    private Set<String> getUnconfirmedDeletes(QueryCountsCache cache) {
        return (Set<String>) ReflectionTestUtils.getField(cache, "unconfirmedDeletes");
    }

    private CuratorFramework getClient() throws InterruptedException {
        // @formatter:off
        CuratorFramework client = CuratorFrameworkFactory.builder()
                        .connectString(server.getConnectString())
                        .namespace(ZOOKEEPER_NAMESPACE)
                        .sessionTimeoutMs(60000)
                        .connectionTimeoutMs(60000)
                        .retryPolicy(new RetryNTimes(10, 1000))
                        .build();
        // @formatter:on
        client.start();
        client.blockUntilConnected(5, TimeUnit.SECONDS);
        return client;
    }

    private SystemLimitProvider getLimitProvider() {
        SystemLimitConfiguration configuration = new SystemLimitConfiguration();
        configuration.setSystemPattern("SYSTEM-03");
        configuration.setCountsAgainstUserLimit(false);
        return new SystemLimitProvider(100, 100, Collections.singleton(configuration), new QueryLogicGroupLimitProvider(100, null));
    }
}
