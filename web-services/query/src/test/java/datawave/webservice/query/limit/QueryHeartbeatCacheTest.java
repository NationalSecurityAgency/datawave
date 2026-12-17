package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeout;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.nodes.PersistentNode;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.CreateMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class QueryHeartbeatCacheTest {

    private TestingServer server;
    private QueryHeartbeatCache cache;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        cache = new QueryHeartbeatCache(10, TimeUnit.MINUTES);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (this.cache != null) {
            this.cache.close(true);
        }
        if (this.server != null) {
            this.server.close();
        }
    }

    @DisplayName("The constructor")
    @Nested
    class ConstructorTests {

        @DisplayName("throws an exception if the cleanup interval is not greater than 0")
        @Test
        void testCleanupIntervalLessThanOne() {
            assertThatThrownBy(() -> new QueryHeartbeatCache(0, TimeUnit.MINUTES)).isInstanceOf(IllegalArgumentException.class)
                            .hasMessage("cleanup interval must be greater than 0");
        }

        @DisplayName("throws an exception if the clean up interval time unit is null")
        @Test
        void testNullCleanupUnit() {
            assertThatThrownBy(() -> new QueryHeartbeatCache(10, null)).isInstanceOf(NullPointerException.class)
                            .hasMessage("cleanup interval unit must not be null");
        }
    }

    @DisplayName("Method put()")
    @Nested
    class PutTests {

        @DisplayName("throws an exception given a null heartbeat")
        @Test
        void testNullHeartbeat() {
            assertThatThrownBy(() -> cache.put(null)).isInstanceOf(NullPointerException.class).hasMessage("heartbeat must not be null");
        }

        @DisplayName("adds a valid heartbeat")
        @Test
        void testPut() throws InterruptedException {
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);
            assertThat(cache.get("queryId") == heartbeat).isTrue();
        }
    }

    @DisplayName("Method getQueryIds()")
    @Nested
    class GetQueryIdsTests {

        @DisplayName("Returns an empty set when the cache is empty")
        @Test
        void testEmptyCache() {
            assertThat(cache.getQueryIds()).isEmpty();
        }

        @DisplayName("Returns the query IDs when the cache is not empty")
        @Test
        void testNonEmptyCache() throws InterruptedException {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            QueryHeartbeat heartbeat3 = createHeartbeat("queryId3");

            cache.put(heartbeat1);
            cache.put(heartbeat2);
            cache.put(heartbeat3);

            assertThat(cache.getQueryIds()).containsExactlyInAnyOrder("queryId1", "queryId2", "queryId3");
        }

        @DisplayName("Returns a copy of the query id set")
        @Test
        void testCacheSafeFromModification() throws InterruptedException {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            QueryHeartbeat heartbeat3 = createHeartbeat("queryId3");

            cache.put(heartbeat1);
            cache.put(heartbeat2);
            cache.put(heartbeat3);

            Set<String> queryIds = cache.getQueryIds();
            queryIds.remove("queryId2");
            queryIds.remove("queryId3");

            assertThat(cache.getQueryIds()).containsExactlyInAnyOrder("queryId1", "queryId2", "queryId3");
        }
    }

    @DisplayName("Method isEmpty()")
    @Nested
    class IsEmptyTests {

        @DisplayName("Returns true when the cache is empty")
        @Test
        void testEmptyCache() {
            assertThat(cache.isEmpty()).isTrue();
        }

        @DisplayName("Returns false when the cache is not empty")
        @Test
        void testNonEmptyCache() throws InterruptedException {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            cache.put(heartbeat1);
            cache.put(heartbeat2);
            assertThat(cache.isEmpty()).isFalse();
        }
    }

    @DisplayName("Method stopAndRemove()")
    @Nested
    class StopAndRemoveTests {

        /**
         * Verify that {@link QueryHeartbeatCache#stopAndRemove(Collection)} removes the heartbeats, and does not throw an error if a mapping is not found.
         */
        @DisplayName("Stops and removes matching heartbeats for a query ID collection")
        @Test
        void testQueryIdCollection() throws InterruptedException {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            QueryHeartbeat heartbeat3 = createHeartbeat("queryId3");
            QueryHeartbeat heartbeat4 = createHeartbeat("queryId4");
            QueryHeartbeat heartbeat5 = createHeartbeat("queryId5");

            cache.put(heartbeat1);
            cache.put(heartbeat2);
            cache.put(heartbeat3);
            cache.put(heartbeat4);
            cache.put(heartbeat5);

            Set<String> queryIds = Set.of("queryId1", "queryId2", "nonExistentQueryId");
            cache.stopAndRemove(queryIds);

            assertThat(cache.getQueryIds()).containsExactlyInAnyOrder("queryId3", "queryId4", "queryId5");
        }

        @DisplayName("Stops and removes heartbeat for a matching query ID")
        @Test
        void testMatchForSingleQueryId() throws InterruptedException {
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);

            cache.stopAndRemove("queryId");

            // The heartbeat is removed from the cache immediately, and stopped in the background.
            assertThat(cache.get("queryId")).isNull();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertNodesStopped(heartbeat));
        }

        @DisplayName("Does not throw an exception for a non-matching query ID")
        @Test
        void testNoMatchForSingleQueryId() {
            assertThatNoException().isThrownBy(() -> cache.stopAndRemove("queryId"));
        }

        @DisplayName("Does not block when Zookeeper is unreachable")
        @Test
        void doesNotBlockWhenZookeeperIsUnreachable() throws Exception {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            cache.put(heartbeat1);
            cache.put(heartbeat2);

            server.stop();

            // Deleting the nodes would block until the client's connection timeout elapses for each attempt.
            assertTimeout(Duration.ofSeconds(5), () -> {
                cache.stopAndRemove("queryId1");
                cache.stopAndRemove(Set.of("queryId2"));
            });
            assertThat(cache.isEmpty()).isTrue();

            // Restart the server so closing the cache in tearDown() does not block.
            server.restart();
        }

        /**
         * Verify that a heartbeat stopped while Zookeeper is unreachable has its node deleted from Zookeeper after Zookeeper becomes reachable.
         */
        @DisplayName("Deletes nodes after Zookeeper is reachable")
        @Test
        void deletesNodesAfterZookeeperIsReachable() throws Exception {
            CuratorFramework client = getClient();
            PersistentNode node = createNode(client, "/heartbeat");
            cache.put(new QueryHeartbeat("queryId", List.of(node)));

            server.stop();
            cache.stopAndRemove("queryId");
            server.restart();

            CuratorFramework observer = getClient();
            await().atMost(Duration.ofSeconds(60)).until(() -> observer.checkExists().forPath("/heartbeat") == null);
            observer.close();
        }

    }

    @DisplayName("Method close()")
    @Nested
    class CloseTests {

        @DisplayName("Clears the internal cache when stopAllHeartbeats is true")
        @Test
        void testWithStoppingHeartbeats() throws InterruptedException {
            cache.put(createHeartbeat("queryId1"));
            cache.put(createHeartbeat("queryId2"));
            cache.put(createHeartbeat("queryId3"));

            cache.close(true);

            assertThat(cache.get("queryId1")).isNull();
            assertThat(cache.get("queryId2")).isNull();
            assertThat(cache.get("queryId3")).isNull();
        }

        @DisplayName("Does not clear the internal cache when stopAllHeartbeats is false")
        @Test
        void testWithoutStoppingHeartbeats() throws InterruptedException {
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);

            cache.close(false);

            assertThat(cache.isEmpty()).isTrue();
            assertThat(heartbeat.isStopped()).isFalse();
            heartbeat.stopWithoutNotifyingListener();
        }

        @DisplayName("Waits for heartbeats to be stopped")
        @Test
        void testWaitsForPendingStops() throws InterruptedException {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            cache.put(heartbeat1);
            cache.put(heartbeat2);

            cache.stopAndRemove("queryId1");
            cache.close(true);

            assertThat(heartbeat1.isStopped()).isTrue();
            assertThat(heartbeat2.isStopped()).isTrue();
            assertNodesStopped(heartbeat1);
            assertNodesStopped(heartbeat2);
        }

        @DisplayName("Does not throw exception after cache is closed")
        @Test
        void testAfterClose() throws InterruptedException {
            cache.close(true);
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);

            assertThatNoException().isThrownBy(() -> cache.stopAndRemove("queryId"));

            assertThat(cache.get("queryId")).isNull();
            assertNodesStopped(heartbeat);
        }
    }

    /**
     * Verifying that stopping a heartbeat after it's been added to the cache will evict itself from the cache.
     */
    @DisplayName("Stopping a heartbeat evicts itself from the cache")
    @Test
    void testStoppingHeartbeatEvictsSelfFromCache() throws InterruptedException, IOException {
        QueryHeartbeat heartbeat = createHeartbeat("queryId");
        cache.put(heartbeat);

        assertThat(cache.get("queryId")).isNotNull();

        // Stopping the heartbeat outside the cache should result in the cache being notified and evicting the heartbeat.
        heartbeat.stop();

        assertThat(cache.get("queryId")).isNull();
    }

    /**
     * Verify that the scheduled cleanup task will remove any stopped heartbeats present in the cache.
     */
    @DisplayName("Periodically cleans up stopped heartbeats")
    @Test
    void testTimedCleanupOfStoppedHeartbeats() throws IOException, InterruptedException {
        // Create a cache with a cleanup interval of 1.5 seconds.
        QueryHeartbeatCache cache = new QueryHeartbeatCache(1500, TimeUnit.MILLISECONDS);

        // Create heartbeats.
        QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
        QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
        QueryHeartbeat heartbeat3 = createHeartbeat("queryId3");
        QueryHeartbeat heartbeat4 = createHeartbeat("queryId4");

        // Add them to the cache.
        cache.put(heartbeat1);
        cache.put(heartbeat2);
        cache.put(heartbeat3);
        cache.put(heartbeat4);

        // Clear the listeners for the first two heartbeats and stop them. They will not evict themselves from the cache.
        heartbeat1.clearListeners();
        heartbeat1.stop();
        heartbeat2.clearListeners();
        heartbeat2.stop();

        // Sleep 2 seconds.
        Thread.sleep(TimeUnit.SECONDS.toMillis(2));

        // Verify that we no longer see the stopped heartbeats in the cache, but do see the still-active heartbeats.
        assertThat(cache.get(heartbeat1.getQueryId())).isNull();
        assertThat(cache.get(heartbeat2.getQueryId())).isNull();
        assertThat(cache.get(heartbeat3.getQueryId())).isNotNull();
        assertThat(cache.get(heartbeat4.getQueryId())).isNotNull();
    }

    private QueryHeartbeat createHeartbeat(String queryId) throws InterruptedException {
        CuratorFramework client = getClient();

        List<PersistentNode> nodes = new ArrayList<>();
        nodes.add(createNode(client, "/path1"));
        nodes.add(createNode(client, "/path2"));
        nodes.add(createNode(client, "/path3"));

        return new QueryHeartbeat(queryId, nodes);
    }

    private CuratorFramework getClient() {
        CuratorFramework client = CuratorFrameworkFactory.newClient(server.getConnectString(), new RetryOneTime(1));
        client.start();
        return client;
    }

    private PersistentNode createNode(CuratorFramework client, String path) throws InterruptedException {
        PersistentNode node = new PersistentNode(client, CreateMode.EPHEMERAL, false, path, new byte[0], false);
        node.start();
        node.waitForInitialCreate(1, TimeUnit.SECONDS);
        return node;
    }

    private void assertNodesStopped(QueryHeartbeat heartbeat) {
        // Verify that all the nodes are started.
        heartbeat.getNodes().forEach(node -> assertThat(node.getActualPath()).isNull());
    }
}
