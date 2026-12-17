package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.ZOOKEEPER_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.apache.hadoop.io.WritableUtils;
import org.apache.zookeeper.data.Stat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ActiveQueryTrackerTest {

    TestingServer server;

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
     * Verify the correct node is made when tracking a new query.
     */
    @Test
    void testTrackingQuery() throws Exception {
        String queryId = UUID.randomUUID().toString();
        String user = "cn=test a. user, ou=example developers, o=example corp, c=us";
        String system = "SERVER-01";
        String queryLogic = "ShardQueryLogic";

        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);
            tracker.trackQuery(queryId, user, system, queryLogic);

            // Verify that the query logic was added under the /queryLogics path.
            assertThat(client.checkExists().forPath("/queryLogics/ShardQueryLogic")).isNotNull();

            // Verify that the node was created as expected in Zookeeper.
            Stat stat = new Stat();
            byte[] data = client.getData().storingStatIn(stat).forPath("/queries/" + queryId);
            assertThat(stat).isNotNull();

            // Verify the node data is correct.
            DataInput dataInput = new DataInputStream(new ByteArrayInputStream(data));
            assertThat(WritableUtils.readString(dataInput)).isEqualTo(user.toLowerCase());
            assertThat(WritableUtils.readString(dataInput)).isEqualTo(system);
            assertThat(WritableUtils.readString(dataInput)).isEqualTo(queryLogic);
        }
    }

    /**
     * Verify that an exception is thrown if we track an already tracked query.
     */
    @Test
    void testQueryCannotBeRetracked() throws Exception {
        String queryId = UUID.randomUUID().toString();
        String user = "cn=test a. user, ou=example developers, o=example corp, c=us";
        String system = "SERVER-01";
        String queryLogic = "ShardQueryLogic";

        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);
            tracker.trackQuery(queryId, user, system, queryLogic);

            assertThatExceptionOfType(QueryAlreadyTrackedException.class).isThrownBy(() -> tracker.trackQuery(queryId, user, system, queryLogic));
        }
    }

    /**
     * Verify that when a heartbeat returned by {@link ActiveQueryTracker#trackQuery(String, String, String, String)} is stopped, that the ephemeral nodes are
     * deleted.
     */
    @Test
    void testStoppingHeartbeat() throws Exception {
        String queryId = UUID.randomUUID().toString();
        String user = "cn=test a. user, ou=example developers, o=example corp, c=us";
        String system = "SERVER-01";
        String queryLogic = "ShardQueryLogic";

        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);
            QueryHeartbeat heartbeat = tracker.trackQuery(queryId, user, system, queryLogic);

            heartbeat.stop();

            // Verify the root queries path was not deleted.
            assertThat(client.checkExists().forPath("/queries")).isNotNull();

            // Verify the query logics node was not affected.
            assertThat(client.checkExists().forPath("/queryLogics/" + queryLogic)).isNotNull();

            // Verify the query ID node was deleted.
            assertThat(client.checkExists().forPath("/queries/" + queryId)).isNull();
        }
    }

    /**
     * Verify that when the creation of a node times out, an exception is thrown.
     */
    @Test
    void testNodeCreationTimeout() throws Exception {
        String queryId = UUID.randomUUID().toString();
        String user = "CN=Test A. User, ou=Example Developers, O=Example Corp, c=US";
        String system = "SERVER-01";
        String queryLogic = "ShardQueryLogic";

        try (CuratorFramework client = getClient()) {
            // Create a very small timeout.
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.NANOSECONDS);

            // @formatter:off
            assertThatThrownBy(() -> tracker.trackQuery(queryId, user, system, queryLogic))
                            .isInstanceOf(QueryLimitException.class)
                            .hasMessage("Failed to track query '" + queryId + "'")
                            .hasRootCauseInstanceOf(NodeCreationTimeoutException.class)
                            .hasRootCauseMessage("Failed to create node in Zookeeper within timeout of 1 NANOSECONDS");
            // @formatter:on
        }
    }

    /**
     * Verify that a blank system is normalized to {@value QueryLimiterUtils#EMPTY_SYSTEM_FROM}.
     */
    @Test
    void testBlankSystemIsNormalized() throws Exception {
        String queryId = UUID.randomUUID().toString();

        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);
            tracker.trackQuery(queryId, "cn=user", "   ", "ShardQueryLogic");

            DataInput dataInput = new DataInputStream(new ByteArrayInputStream(client.getData().forPath("/queries/" + queryId)));
            assertThat(WritableUtils.readString(dataInput)).isEqualTo("cn=user");
            assertThat(WritableUtils.readString(dataInput)).isEqualTo(QueryLimiterUtils.EMPTY_SYSTEM_FROM);
        }
    }

    /**
     * Verify that a blank user DN or query logic is rejected, and no nodes are created.
     */
    @Test
    void testBlankUserDnOrQueryLogicIsRejected() throws Exception {
        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);

            assertThatThrownBy(() -> tracker.trackQuery("query1", "  ", "SERVER-01", "ShardQueryLogic")).isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("userDn cannot be null or blank");
            assertThatThrownBy(() -> tracker.trackQuery("query2", "cn=user", "SERVER-01", "  ")).isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("queryLogic cannot be null or blank");

            assertThat(client.checkExists().forPath("/queries")).isNull();
            assertThat(client.checkExists().forPath("/queryLogics")).isNull();
        }
    }

    /**
     * Verify that the query logic node is not created if the query logic cache already contains the query logic, and is created otherwise.
     */
    @Test
    void testQueryLogicNodeSkippedWhenCached() throws Exception {
        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, "CachedQueryLogic"::equals, 1, TimeUnit.SECONDS);
            String cachedQueryId = UUID.randomUUID().toString();
            String uncachedQueryId = UUID.randomUUID().toString();
            tracker.trackQuery(cachedQueryId, "cn=user", "SERVER-01", "CachedQueryLogic");
            tracker.trackQuery(uncachedQueryId, "cn=user", "SERVER-01", "UncachedQueryLogic");

            // Both queries are tracked.
            assertThat(client.checkExists().forPath("/queries/" + cachedQueryId)).isNotNull();
            assertThat(client.checkExists().forPath("/queries/" + uncachedQueryId)).isNotNull();

            // Only the query logic missing from the cache was created.
            assertThat(client.checkExists().forPath("/queryLogics/CachedQueryLogic")).isNull();
            assertThat(client.checkExists().forPath("/queryLogics/UncachedQueryLogic")).isNotNull();
        }
    }

    /**
     * Verify that whether a query logic is tracked is checked each time a query is tracked, rather than once when the tracker is created.
     */
    @Test
    void testQueryLogicTrackedCheckedOnEachCall() throws Exception {
        Set<String> trackedQueryLogics = ConcurrentHashMap.newKeySet();
        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, trackedQueryLogics::contains, 1, TimeUnit.SECONDS);

            // The query logic is reported as tracked only after the tracker was created, so its node is not created.
            trackedQueryLogics.add("LaterQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), "cn=user", "SERVER-01", "LaterQueryLogic");

            assertThat(client.checkExists().forPath("/queryLogics/LaterQueryLogic")).isNull();
        }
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
}
