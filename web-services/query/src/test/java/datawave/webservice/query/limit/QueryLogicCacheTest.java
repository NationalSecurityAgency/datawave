package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.QUERY_LOGICS_ROOT_PATH;
import static datawave.webservice.query.limit.QueryLimiterUtils.ZOOKEEPER_NAMESPACE;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

class QueryLogicCacheTest {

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
     * Verify that when there are no preexisting nodes under the path {@value QueryLimiterUtils#QUERY_LOGICS_ROOT_PATH} in Zookeeper, no query logics will be
     * present in the initial cache.
     */
    @Test
    void testNoInitialQueryLogicsInZookeeper() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryLogicCache cache = new QueryLogicCache(client);

            // Wait until the cache is initialized.
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Assert that initially, there are no cached query logics.
            assertThat(cache.getQueryLogics()).isEmpty();
        }
    }

    /**
     * Verify that when there are preexisting nodes under the path {@value QueryLimiterUtils#QUERY_LOGICS_ROOT_PATH} in Zookeeper, those query logics will be
     * present in the initial cache.
     */
    @Test
    void testInitialQueryLogicsInZookeeper() throws Exception {
        try (CuratorFramework client = getClient()) {
            // Create some initial pre-existing query logics.
            client.createContainers(QUERY_LOGICS_ROOT_PATH);
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/ShardQueryLogic");
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/TLDQueryLogic");
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");

            QueryLogicCache cache = new QueryLogicCache(client);

            // Wait until the cache is initialized.
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Verify the initial set of query logics.
            assertThat(cache.getQueryLogics()).containsExactlyInAnyOrder("ShardQueryLogic", "TLDQueryLogic", "EventQueryLogic");
        }
    }

    /**
     * Verify that when a new query logic is added under the path {@value QueryLimiterUtils#QUERY_LOGICS_ROOT_PATH} via {@link ActiveQueryTracker}, that the
     * query logic is added to the cache, and its creation is supplied to any registered listeners.
     */
    @Test
    void testCreationOfQueryLogic() throws Exception {
        try (CuratorFramework client = getClient()) {
            ActiveQueryTracker tracker = new ActiveQueryTracker(client, 1, TimeUnit.SECONDS);
            QueryLogicCache cache = new QueryLogicCache(client);

            // Wait until the cache is initialized.
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Add two listeners that will update the contents of two separate sets.
            Set<String> listeningSetA = new HashSet<>();
            cache.addListener(createListener(listeningSetA));
            Set<String> listeningSetB = new HashSet<>();
            cache.addListener(createListener(listeningSetB));

            // Assert that initially, there are no cached query logics.
            assertThat(cache.getQueryLogics()).isEmpty();

            String user = "CN=Test A. User, ou=Example Developers, O=Example Corp, c=US";
            String system = "SERVER-01";

            // Track several queries with different query logics, some repeated.
            tracker.trackQuery(UUID.randomUUID().toString(), user, system, "ShardQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), user, system, "ShardQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), user, system, "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), user, system, "EventQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), user, system, "TLDQueryLogic");
            tracker.trackQuery(UUID.randomUUID().toString(), user, system, "EdgeQueryLogic");

            // Wait until the paths are created and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Assert that the correct query logics are cached.
                assertThat(cache.getQueryLogics()).containsExactlyInAnyOrder("ShardQueryLogic", "EventQueryLogic", "TLDQueryLogic", "EdgeQueryLogic");

                // Assert that the listening sets were updated with the query logics.
                assertThat(listeningSetA).containsExactlyInAnyOrder("ShardQueryLogic", "EventQueryLogic", "TLDQueryLogic", "EdgeQueryLogic");
                assertThat(listeningSetB).containsExactlyInAnyOrder("ShardQueryLogic", "EventQueryLogic", "TLDQueryLogic", "EdgeQueryLogic");
            });
        }
    }

    /**
     * Verify that when an existing query logic under the path {@value QueryLimiterUtils#QUERY_LOGICS_ROOT_PATH} is deleted, that the query logic is removed
     * from the cache, and its deletion is supplied to any registered listeners.
     */
    @Test
    void testDeletionOfQueryLogic() throws Exception {
        try (CuratorFramework client = getClient()) {
            // Create some initial pre-existing query logics.
            client.createContainers(QUERY_LOGICS_ROOT_PATH);
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/ShardQueryLogic");
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/TLDQueryLogic");
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");

            QueryLogicCache cache = new QueryLogicCache(client);

            // Wait until the cache is initialized.
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Assert that the correct query logics are cached.
            assertThat(cache.getQueryLogics()).containsExactlyInAnyOrder("ShardQueryLogic", "EventQueryLogic", "TLDQueryLogic");

            // Add two listeners that will update the contents of two separate sets that reflect the cached query logics.
            Set<String> listeningSetA = new HashSet<>(cache.getQueryLogics());
            cache.addListener(createListener(listeningSetA));
            Set<String> listeningSetB = new HashSet<>(cache.getQueryLogics());
            cache.addListener(createListener(listeningSetB));

            // Delete some of the query logic nodes.
            client.delete().forPath(QUERY_LOGICS_ROOT_PATH + "/ShardQueryLogic");
            client.delete().forPath(QUERY_LOGICS_ROOT_PATH + "/TLDQueryLogic");

            // Wait until the paths are deleted and caches are updated.
            Awaitility.await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                // Assert that the correct query logics are cached.
                assertThat(cache.getQueryLogics()).containsExactlyInAnyOrder("EventQueryLogic");

                // Assert that the listening sets were also updated.
                assertThat(listeningSetA).containsExactlyInAnyOrder("EventQueryLogic");
                assertThat(listeningSetB).containsExactlyInAnyOrder("EventQueryLogic");
            });
        }
    }

    /**
     * Verify that a query logic applied locally is reflected immediately and notifies listeners once, and that the later create event for the same query logic
     * does not add it again.
     */
    @Test
    void testApplyLocalCreate() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            List<String> notifications = new CopyOnWriteArrayList<>();
            cache.addListener(createListener(notifications));

            // Apply the query logic locally.
            cache.applyLocalCreate("EventQueryLogic");

            assertThat(cache.getQueryLogics()).containsExactly("EventQueryLogic");
            assertThat(notifications).containsExactly("EventQueryLogic");

            // Applying the same query logic locally again does not notify listeners.
            cache.applyLocalCreate("EventQueryLogic");
            assertThat(notifications).containsExactly("EventQueryLogic");

            // Track the query logic in Zookeeper. The create event is eventually handled, and the query logic is still present once.
            client.create().creatingParentsIfNeeded().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> notifications.size() == 2);
            assertThat(cache.getQueryLogics()).containsExactly("EventQueryLogic");
        }
    }

    /**
     * Verify that a query logic applied locally is still present after a rebuild, even if the backing Zookeeper cache does not reflect it yet.
     */
    @Test
    void testRebuildRetainsUnconfirmedLocalCreate() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Apply a query logic locally without creating its node, and trigger a rebuild.
            cache.applyLocalCreate("EventQueryLogic");
            cache.rebuildLocalCaches();

            assertThat(cache.getQueryLogics()).containsExactly("EventQueryLogic");
            assertThat(getUnconfirmedCreates(cache)).containsExactly("EventQueryLogic");
        }
    }

    /**
     * Verify that once the create event for a query logic applied locally is handled, the query logic is no longer retained across rebuilds on its own, so that
     * a later deletion of its node is not undone by a rebuild.
     */
    @Test
    void testCreateEventConfirmsLocalCreate() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            // Apply the query logic locally, then create its node. Once its create event is handled, it is no longer unconfirmed.
            cache.applyLocalCreate("EventQueryLogic");
            client.create().creatingParentsIfNeeded().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> getUnconfirmedCreates(cache).isEmpty());
            assertThat(cache.getQueryLogics()).containsExactly("EventQueryLogic");

            // Delete the node and wait for its delete event. A rebuild does not bring the query logic back.
            client.delete().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> !cache.contains("EventQueryLogic"));
            cache.rebuildLocalCaches();
            assertThat(cache.getQueryLogics()).isEmpty();
        }
    }

    /**
     * Verify that applying a query logic locally that is already present does not track it as unconfirmed, so that a later deletion of its node is not undone
     * by a rebuild.
     */
    @Test
    void testLocalCreateOfPresentQueryLogicIsNotRetained() throws Exception {
        try (CuratorFramework client = getClient()) {
            client.create().creatingParentsIfNeeded().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);
            assertThat(cache.getQueryLogics()).containsExactly("EventQueryLogic");

            cache.applyLocalCreate("EventQueryLogic");
            assertThat(getUnconfirmedCreates(cache)).isEmpty();

            // Delete the node and wait for its delete event. A rebuild does not bring the query logic back.
            client.delete().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> !cache.contains("EventQueryLogic"));
            cache.rebuildLocalCaches();
            assertThat(cache.getQueryLogics()).isEmpty();
        }
    }

    /**
     * Verify that a rebuild notifies listeners of query logics that it adds or removes, e.g. for nodes created or deleted while disconnected, and does not
     * notify them of query logics that are unchanged.
     */
    @Test
    void testRebuildNotifiesListenersOfDifferences() throws Exception {
        try (CuratorFramework client = getClient()) {
            client.create().creatingParentsIfNeeded().forPath(QUERY_LOGICS_ROOT_PATH + "/ShardQueryLogic");
            client.create().forPath(QUERY_LOGICS_ROOT_PATH + "/EventQueryLogic");
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            List<String> created = new CopyOnWriteArrayList<>();
            List<String> deleted = new CopyOnWriteArrayList<>();
            cache.addListener(createListener(created, deleted));

            // Simulate missed events: the local mirror lacks EventQueryLogic (created while disconnected) and has TLDQueryLogic (deleted while
            // disconnected).
            Set<String> queryLogics = getQueryLogics(cache);
            queryLogics.remove("EventQueryLogic");
            queryLogics.add("TLDQueryLogic");

            cache.rebuildLocalCaches();

            assertThat(cache.getQueryLogics()).containsExactlyInAnyOrder("ShardQueryLogic", "EventQueryLogic");
            assertThat(created).containsExactly("EventQueryLogic");
            assertThat(deleted).containsExactly("TLDQueryLogic");
        }
    }

    /**
     * Verify that a rebuild does not notify listeners when the query logics are unchanged, including those applied locally that are retained.
     */
    @Test
    void testRebuildWithoutDifferencesDoesNotNotifyListeners() throws Exception {
        try (CuratorFramework client = getClient()) {
            client.create().creatingParentsIfNeeded().forPath(QUERY_LOGICS_ROOT_PATH + "/ShardQueryLogic");
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);
            cache.applyLocalCreate("EventQueryLogic");

            List<String> created = new CopyOnWriteArrayList<>();
            List<String> deleted = new CopyOnWriteArrayList<>();
            cache.addListener(createListener(created, deleted));

            cache.rebuildLocalCaches();

            assertThat(cache.getQueryLogics()).containsExactlyInAnyOrder("ShardQueryLogic", "EventQueryLogic");
            assertThat(created).isEmpty();
            assertThat(deleted).isEmpty();
        }
    }

    @SuppressWarnings("unchecked")
    private Set<String> getQueryLogics(QueryLogicCache cache) {
        return (Set<String>) ReflectionTestUtils.getField(cache, "queryLogics");
    }

    /**
     * Verify that adding a listener with an initializer passes the current query logics to the initializer, and that a query logic added while the initializer
     * runs is notified to the listener rather than missed.
     */
    @Test
    void testAddListenerWithInitializerMissesNoUpdates() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);
            cache.applyLocalCreate("ShardQueryLogic");

            // Hold the initializer once it has received the current query logics.
            CountDownLatch initializing = new CountDownLatch(1);
            CountDownLatch releaseInitializer = new CountDownLatch(1);
            Set<String> initial = ConcurrentHashMap.newKeySet();
            List<String> created = new CopyOnWriteArrayList<>();
            List<String> deleted = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> adding = CompletableFuture.runAsync(() -> cache.addListener(createListener(created, deleted), (queryLogics) -> {
                initial.addAll(queryLogics);
                initializing.countDown();
                try {
                    releaseInitializer.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }));
            assertThat(initializing.await(10, TimeUnit.SECONDS)).isTrue();

            // A query logic added while the initializer runs waits until the listener has been added.
            CompletableFuture<Void> create = CompletableFuture.runAsync(() -> cache.applyLocalCreate("EventQueryLogic"));
            assertThatThrownBy(() -> create.get(500, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);

            releaseInitializer.countDown();
            adding.get(10, TimeUnit.SECONDS);
            create.get(10, TimeUnit.SECONDS);

            assertThat(initial).containsExactly("ShardQueryLogic");
            assertThat(created).containsExactly("EventQueryLogic");
            assertThat(deleted).isEmpty();
            cache.close();
        }
    }

    private QueryLogicsUpdateListener createListener(List<String> created, List<String> deleted) {
        return new QueryLogicsUpdateListener() {

            @Override
            public void forCreate(String queryLogic) {
                created.add(queryLogic);
            }

            @Override
            public void forDelete(String queryLogic) {
                deleted.add(queryLogic);
            }
        };
    }

    /**
     * Verify that closing the cache clears query logics applied locally.
     */
    @Test
    void testCloseClearsUnconfirmedLocalCreates() throws Exception {
        try (CuratorFramework client = getClient()) {
            QueryLogicCache cache = new QueryLogicCache(client);
            Awaitility.await("Healthy cache").atMost(Duration.ofSeconds(5)).until(cache::isHealthy);

            cache.applyLocalCreate("EventQueryLogic");
            cache.close();

            assertThat(cache.getQueryLogics()).isEmpty();
            assertThat(getUnconfirmedCreates(cache)).isEmpty();
        }
    }

    @SuppressWarnings("unchecked")
    private Set<String> getUnconfirmedCreates(QueryLogicCache cache) {
        return (Set<String>) ReflectionTestUtils.getField(cache, "unconfirmedCreates");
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

    private QueryLogicsUpdateListener createListener(Collection<String> set) {
        return new QueryLogicsUpdateListener() {

            @Override
            public void forCreate(String queryLogic) {
                set.add(queryLogic);
            }

            @Override
            public void forDelete(String queryLogic) {
                set.remove(queryLogic);
            }
        };
    }

}
