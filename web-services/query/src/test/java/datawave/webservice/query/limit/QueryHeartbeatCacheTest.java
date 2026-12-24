package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.ZOOKEEPER_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNoException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.nodes.PersistentNode;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.CreateMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class QueryHeartbeatCacheTest {

    private TestingServer server;
    private CuratorFramework client;
    private QueryHeartbeatCache cache;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        // @formatter:off
        client = CuratorFrameworkFactory.builder()
                        .connectString(server.getConnectString())
                        .namespace(ZOOKEEPER_NAMESPACE)
                        .sessionTimeoutMs(60000)
                        .connectionTimeoutMs(60000)
                        .retryPolicy(new RetryNTimes(10, 1000))
                        .build();
        // @formatter:on
        client.start();
        cache = new QueryHeartbeatCache(10, TimeUnit.MINUTES);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (this.cache != null) {
            this.cache.close(client);
        }
        if (this.client != null) {
            this.client.close();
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

        @DisplayName("throws an exception without adding or stopping the heartbeat if the cache is closed")
        @Test
        void testPutAfterCloseLeavesHeartbeatUntouched() {
            QueryHeartbeat heartbeat = mock(QueryHeartbeat.class);
            when(heartbeat.getQueryId()).thenReturn("queryId");
            cache.close(disconnectedClient());

            assertThatThrownBy(() -> cache.put(heartbeat)).isInstanceOf(IllegalStateException.class).hasMessage("QueryHeartbeatCache has been closed");

            // The heartbeat was rejected before being added, so the caller remains responsible for it.
            assertThat(cache.isEmpty()).isTrue();
            verify(heartbeat, never()).addListener(any());
            verify(heartbeat, never()).stopWithoutNotifyingListener();
        }

        @DisplayName("removes, stops, and rejects the heartbeat if the cache is closed while it is being added")
        @Test
        void testCloseDuringPut() {
            QueryHeartbeat heartbeat = mock(QueryHeartbeat.class);
            when(heartbeat.getQueryId()).thenReturn("queryId");
            // Close the cache after put() has checked that the cache is open, but before the heartbeat is added to the cache. The cache is closed with a
            // disconnected client so that close() clears the cache without stopping any heartbeats.
            doAnswer(invocation -> {
                cache.close(disconnectedClient());
                return null;
            }).when(heartbeat).addListener(any());

            assertThatThrownBy(() -> cache.put(heartbeat)).isInstanceOf(IllegalStateException.class).hasMessage("QueryHeartbeatCache has been closed");

            // The heartbeat must not be left in the closed cache, and must be stopped since close() did not see it. The stop executor is shut down, so the
            // heartbeat is stopped in the calling thread before put() returns.
            assertThat(cache.get("queryId")).isNull();
            assertThat(cache.isEmpty()).isTrue();
            verify(heartbeat).stopWithoutNotifyingListener();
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
            // Only the query IDs that were present in the cache are returned.
            assertThat(cache.stopAndRemove(queryIds)).containsExactlyInAnyOrder("queryId1", "queryId2");

            assertThat(cache.getQueryIds()).containsExactlyInAnyOrder("queryId3", "queryId4", "queryId5");
        }

        @DisplayName("Stops and removes heartbeat for a matching query ID")
        @Test
        void testMatchForSingleQueryId() throws InterruptedException {
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);

            assertThat(cache.stopAndRemove("queryId")).isTrue();

            // The heartbeat is removed from the cache immediately, and stopped in the background.
            assertThat(cache.get("queryId")).isNull();
            await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertNodesStopped(heartbeat));
        }

        @DisplayName("Does not throw an exception for a non-matching query ID")
        @Test
        void testNoMatchForSingleQueryId() {
            assertThatNoException().isThrownBy(() -> assertThat(cache.stopAndRemove("queryId")).isFalse());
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
            PersistentNode node = createNode(client);
            cache.put(new QueryHeartbeat("queryId", node));

            server.stop();
            cache.stopAndRemove("queryId");
            server.restart();

            await().atMost(Duration.ofSeconds(60)).until(() -> client.checkExists().forPath("/heartbeat") == null);
        }

    }

    @DisplayName("Method close()")
    @Nested
    class CloseTests {

        @DisplayName("Clears the internal cache when the client is connected")
        @Test
        void testWithStoppingHeartbeats() throws InterruptedException {
            cache.put(createHeartbeat("queryId1"));
            cache.put(createHeartbeat("queryId2"));
            cache.put(createHeartbeat("queryId3"));

            cache.close(client);

            assertThat(cache.get("queryId1")).isNull();
            assertThat(cache.get("queryId2")).isNull();
            assertThat(cache.get("queryId3")).isNull();
        }

        @DisplayName("Clears the internal cache without stopping heartbeats when the client is disconnected")
        @Test
        void testWithoutStoppingHeartbeats() throws InterruptedException {
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);

            cache.close(disconnectedClient());

            assertThat(cache.isEmpty()).isTrue();
            assertThat(heartbeat.isStopped()).isFalse();
            heartbeat.stopWithoutNotifyingListener();
        }

        @DisplayName("Does not wait for pending stops when the client is disconnected")
        @Test
        void testDoesNotWaitForPendingStops() throws InterruptedException {
            // Create a heartbeat whose stop blocks until released.
            CountDownLatch stopStarted = new CountDownLatch(1);
            CountDownLatch releaseStop = new CountDownLatch(1);
            QueryHeartbeat heartbeat = mock(QueryHeartbeat.class);
            when(heartbeat.getQueryId()).thenReturn("queryId");
            doAnswer(invocation -> {
                stopStarted.countDown();
                releaseStop.await(30, TimeUnit.SECONDS);
                return null;
            }).when(heartbeat).stopWithoutNotifyingListener();
            cache.put(heartbeat);

            try {
                cache.stopAndRemove("queryId");
                assertThat(stopStarted.await(5, TimeUnit.SECONDS)).isTrue();

                assertTimeout(Duration.ofSeconds(5), () -> cache.close(disconnectedClient()));
            } finally {
                releaseStop.countDown();
            }
        }

        @DisplayName("Interrupts pending stops that do not complete in time when the client is connected")
        @Test
        void testInterruptsPendingStopsAfterTimeout() throws InterruptedException {
            // Create a heartbeat whose stop blocks until it is interrupted.
            CountDownLatch stopStarted = new CountDownLatch(1);
            CountDownLatch stopInterrupted = new CountDownLatch(1);
            QueryHeartbeat heartbeat = mock(QueryHeartbeat.class);
            when(heartbeat.getQueryId()).thenReturn("queryId");
            doAnswer(invocation -> {
                stopStarted.countDown();
                try {
                    new CountDownLatch(1).await(60, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    stopInterrupted.countDown();
                    throw e;
                }
                return null;
            }).when(heartbeat).stopWithoutNotifyingListener();
            // Use a short stop executor timeout to avoid waiting out the default.
            QueryHeartbeatCache shortTimeoutCache = new QueryHeartbeatCache(10, TimeUnit.MINUTES, 1, TimeUnit.SECONDS);
            shortTimeoutCache.put(heartbeat);

            shortTimeoutCache.stopAndRemove("queryId");
            assertThat(stopStarted.await(5, TimeUnit.SECONDS)).isTrue();

            // The close only waits for pending stops if the client is connected. The client is started without waiting for it to connect, so wait here.
            assertThat(client.blockUntilConnected(5, TimeUnit.SECONDS)).isTrue();

            // The close waits for the stop executor's timeout, and then interrupts the blocked stop.
            assertTimeout(Duration.ofSeconds(5), () -> shortTimeoutCache.close(client));
            assertThat(stopInterrupted.await(5, TimeUnit.SECONDS)).isTrue();
        }

        @DisplayName("Waits for heartbeats to be stopped")
        @Test
        void testWaitsForPendingStops() throws InterruptedException {
            QueryHeartbeat heartbeat1 = createHeartbeat("queryId1");
            QueryHeartbeat heartbeat2 = createHeartbeat("queryId2");
            cache.put(heartbeat1);
            cache.put(heartbeat2);

            cache.stopAndRemove("queryId1");
            cache.close(client);

            assertThat(heartbeat1.isStopped()).isTrue();
            assertThat(heartbeat2.isStopped()).isTrue();
            assertNodesStopped(heartbeat1);
            assertNodesStopped(heartbeat2);
        }

        @DisplayName("Rejects new heartbeats after the cache is closed")
        @Test
        void testPutAfterClose() throws InterruptedException {
            cache.close(client);
            QueryHeartbeat heartbeat = createHeartbeat("queryId");

            try {
                assertThatThrownBy(() -> cache.put(heartbeat)).isInstanceOf(IllegalStateException.class).hasMessage("QueryHeartbeatCache has been closed");
                assertThat(cache.get("queryId")).isNull();
            } finally {
                heartbeat.stopWithoutNotifyingListener();
            }
        }

        @DisplayName("Allows heartbeats to be stopped after the cache is closed")
        @Test
        void testStopAfterClose() throws InterruptedException {
            QueryHeartbeat heartbeat = createHeartbeat("queryId");
            cache.put(heartbeat);
            // Close with a disconnected client so that the heartbeat is cleared from the cache without being stopped.
            cache.close(disconnectedClient());

            // Stopping the heartbeat notifies the cache via its listener, which must not throw after the cache is closed.
            assertThatNoException().isThrownBy(heartbeat::stop);
            assertThatNoException().isThrownBy(() -> cache.stopAndRemove("queryId"));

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

        // Wait until the cleanup task has run and removed the stopped heartbeats.
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            assertThat(cache.get(heartbeat1.getQueryId())).isNull();
            assertThat(cache.get(heartbeat2.getQueryId())).isNull();
        });

        // Verify that the still-active heartbeats remain in the cache.
        assertThat(cache.get(heartbeat3.getQueryId())).isNotNull();
        assertThat(cache.get(heartbeat4.getQueryId())).isNotNull();
    }

    private QueryHeartbeat createHeartbeat(String queryId) throws InterruptedException {
        PersistentNode node = createNode(client);
        return new QueryHeartbeat(queryId, node);
    }

    private PersistentNode createNode(CuratorFramework client) throws InterruptedException {
        PersistentNode node = new PersistentNode(client, CreateMode.EPHEMERAL, false, "/path", new byte[0], false);
        node.start();
        node.waitForInitialCreate(1, TimeUnit.SECONDS);
        return node;
    }

    private void assertNodesStopped(QueryHeartbeat heartbeat) {
        assertThat(heartbeat.getNode().getActualPath()).isNull();
    }

    /**
     * Return a mock Zookeeper client that reports it is not connected.
     */
    private static CuratorFramework disconnectedClient() {
        return mock(CuratorFramework.class, RETURNS_DEEP_STUBS);
    }
}
