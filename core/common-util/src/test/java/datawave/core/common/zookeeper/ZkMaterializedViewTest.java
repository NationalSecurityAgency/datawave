package datawave.core.common.zookeeper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.EnumSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.listen.Listenable;
import org.apache.curator.framework.listen.ListenerManager;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.data.Stat;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.InOrder;

public class ZkMaterializedViewTest {

    private static final String ROOT = "/localZkCacheTest";
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final Set<CuratorCacheListener.Type> ALL_TYPES = EnumSet.allOf(CuratorCacheListener.Type.class);

    private TestingServer server;
    private CuratorFramework client;
    private TestZkMaterializedView view;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer(true);
        client = CuratorFrameworkFactory.builder().connectString(server.getConnectString()).sessionTimeoutMs(10000).connectionTimeoutMs(1000)
                        .retryPolicy(new RetryOneTime(100)).build();
        client.start();
        client.blockUntilConnected(10, TimeUnit.SECONDS);
        client.create().creatingParentsIfNeeded().forPath(ROOT);
    }

    @AfterEach
    void tearDown() throws Exception {
        if (view != null) {
            view.close();
        }
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @Nested
    @DisplayName("View initialization")
    class Initialization {

        @Test
        @DisplayName("has an initial unhealthy state before the curator view is started")
        void testUnhealthyBeforeStart() {
            view = new TestZkMaterializedView(client, ALL_TYPES);
            assertThat(view.isHealthy()).isFalse();
            assertThat(view.rebuildCount.get()).isZero();
        }

        @Test
        @DisplayName("triggers a rebuild and marks the view healthy upon success")
        void testInitializationTriggersRebuild() {
            view = new TestZkMaterializedView(client, ALL_TYPES);
            view.start();

            awaitHealthy(true);
            assertThat(view.rebuildCount.get()).isEqualTo(1);
        }

        @Test
        @DisplayName("triggers a rebuild and markes the view unhealthy upon failure")
        void testFailedRebuildOnInitializationLeavesViewUnhealthy() {
            view = new TestZkMaterializedView(client, ALL_TYPES);
            view.failOnRebuild = true;
            view.start();

            Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.rebuildCount.get()).isEqualTo(1));
            assertThat(view.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("does not react to connection state changes before start() is called")
        void testConnectionStateIgnoredBeforeStart() throws Exception {
            view = new TestZkMaterializedView(client, ALL_TYPES);

            restartServerAndAwaitReconnect();

            assertNoRebuildOrHealthChange(0);
        }
    }

    @Nested
    @DisplayName("Method start()")
    class Start {

        private Listenable<ConnectionStateListener> mockListenable;
        private MockCacheView mockView;

        @BeforeEach
        @SuppressWarnings("unchecked")
        void setUpMocks() {
            CuratorFramework mockClient = mock(CuratorFramework.class, RETURNS_DEEP_STUBS);
            when(mockClient.getZookeeperClient().isConnected()).thenReturn(true);
            mockListenable = mock(Listenable.class);
            when(mockClient.getConnectionStateListenable()).thenReturn(mockListenable);
            mockView = new MockCacheView(mockClient);
        }

        @Test
        @DisplayName("registers the connection state listener, then starts the cache")
        void testStartRegistersListener() {
            mockView.start();

            InOrder inOrder = inOrder(mockListenable, mockView.currentCache());
            inOrder.verify(mockListenable).addListener(mockView.connectionStateListener());
            inOrder.verify(mockView.currentCache()).start();
            verify(mockView.currentCache(), never()).close();
        }

        @Test
        @DisplayName("replaces the cache once started if the connection is reestablished while the cache is starting")
        void testReconnectedWhileStartingReplacesCache() throws Exception {
            // Deliver connection state changes to the listeners registered with the client, on another thread as Curator does.
            List<ConnectionStateListener> listeners = new CopyOnWriteArrayList<>();
            doAnswer(invocation -> listeners.add(invocation.getArgument(0))).when(mockListenable).addListener(any());
            CuratorCache firstCache = mockView.firstCache;
            AtomicReference<Thread> notifier = new AtomicReference<>();
            doAnswer(invocation -> {
                Thread thread = new Thread(() -> listeners.forEach(listener -> listener.stateChanged(null, ConnectionState.RECONNECTED)));
                thread.start();
                notifier.set(thread);
                return null;
            }).when(firstCache).start();

            mockView.start();
            notifier.get().join(TIMEOUT.toMillis());

            // The first cache may have started before the connection was reestablished, so it is replaced.
            assertThat(mockView.currentCache()).isNotSameAs(firstCache);
            verify(firstCache).close();
            verify(mockView.currentCache()).start();
        }

        @Test
        @DisplayName("removes the listener, closes the cache and the view, and rethrows if the cache fails to start")
        void testCacheStartFailure() {
            doThrow(new IllegalStateException("cache start failure")).when(mockView.firstCache).start();

            assertThatThrownBy(mockView::start).isInstanceOf(RuntimeException.class).hasMessage("Error when starting view")
                            .hasRootCauseMessage("cache start failure");
            verify(mockListenable).removeListener(mockView.connectionStateListener());
            verify(mockView.currentCache()).close();
            assertThat(mockView.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("does not replace the cache if the connection is reestablished while a failed start is in progress")
        void testReconnectedDuringFailedStartIgnored() throws Exception {
            CuratorCache firstCache = mockView.firstCache;
            doThrow(new IllegalStateException("cache start failure")).when(firstCache).start();
            assertThatThrownBy(mockView::start).isInstanceOf(RuntimeException.class);

            // A connection state change delivered to the listener before it was removed.
            mockView.connectionStateListener().stateChanged(null, ConnectionState.RECONNECTED);

            assertThat(mockView.currentCache()).isSameAs(firstCache);
            assertThat(mockView.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("closes the cache without starting it, and rethrows if the listener cannot be registered")
        void testListenerRegistrationFailure() {
            doThrow(new IllegalStateException("listener failure")).when(mockListenable).addListener(any());

            assertThatThrownBy(mockView::start).isInstanceOf(RuntimeException.class).hasMessage("Error when starting view")
                            .hasRootCauseMessage("listener failure");
            verify(mockView.currentCache(), never()).start();
            verify(mockView.currentCache()).close();
            assertThat(mockView.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("throws if called a second time, without closing the cache")
        void testSecondStartDoesNotCloseCache() {
            mockView.start();

            assertThatThrownBy(mockView::start).isInstanceOf(IllegalStateException.class).hasMessage("view has already been started");
            verify(mockView.currentCache()).start();
            verify(mockListenable).addListener(mockView.connectionStateListener());
            verify(mockView.currentCache(), never()).close();
        }

        @Test
        @DisplayName("throws if called a second time, and the view keeps handling events")
        void testSecondStartKeepsViewRunning() throws Exception {
            view = startCache();

            assertThatThrownBy(view::start).isInstanceOf(IllegalStateException.class).hasMessage("view has already been started");

            client.create().forPath(ROOT + "/afterSecondStart", bytes("a"));
            Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.created).contains(ROOT + "/afterSecondStart"));
            assertThat(view.isHealthy()).isTrue();
        }

        @Test
        @DisplayName("throws if the view has been closed, without starting the cache")
        void testStartAfterClose() {
            mockView.close();

            assertThatThrownBy(mockView::start).isInstanceOf(IllegalStateException.class).hasMessage("view has been closed");
            assertThat(mockView.createCount.get()).isZero();
            assertThat(mockView.currentCache()).isNull();
            verify(mockListenable, never()).addListener(any());
        }

        @Test
        @DisplayName("creates the cache, not the constructor")
        void testCacheCreatedOnStart() {
            assertThat(mockView.createCount.get()).isZero();
            assertThat(mockView.currentCache()).isNull();

            mockView.start();

            assertThat(mockView.createCount.get()).isEqualTo(1);
            assertThat(mockView.currentCache()).isSameAs(mockView.firstCache);
        }

        @Test
        @DisplayName("by default creates a cache of the node tree at the path given to the constructor")
        void testDefaultCacheUsesPath() throws Exception {
            String otherRoot = ROOT + "Other";
            client.create().creatingParentsIfNeeded().forPath(otherRoot + "/node", bytes("a"));
            view = new TestZkMaterializedView(client, ALL_TYPES, otherRoot);
            view.start();

            awaitHealthy(true);
            assertThat(view.currentCache().get(otherRoot + "/node")).isPresent();
        }

        @Test
        @DisplayName("closes the view without registering the listener, and rethrows if the cache cannot be created")
        void testCacheCreationFailure() {
            mockView.failOnCreate = true;

            assertThatThrownBy(mockView::start).isInstanceOf(RuntimeException.class).hasMessage("Error when starting view")
                            .hasRootCauseMessage("cache create failure");
            verify(mockListenable, never()).addListener(any());
            assertThat(mockView.currentCache()).isNull();
            assertThat(mockView.isHealthy()).isFalse();
            assertThatThrownBy(mockView::start).isInstanceOf(IllegalStateException.class).hasMessage("view has been closed");
        }
    }

    @Nested
    @DisplayName("When a node")
    class NodeEvents {

        @Nested
        @DisplayName("is created")
        class CreationEvents {

            @Test
            @DisplayName("the node is passed to handleCreate()")
            void testNoException() throws Exception {
                view = startCache();

                client.create().forPath(ROOT + "/a", bytes("a"));
                client.create().forPath(ROOT + "/b", bytes("b"));

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.created).contains(ROOT + "/a", ROOT + "/b"));
                assertThat(view.deleted).isEmpty();
            }

            @Test
            @DisplayName("exceptions in handleCreate() are caught and later events are still handled")
            void testException() throws Exception {
                view = startCache();
                view.failOnCreate = ROOT + "/bad";

                client.create().forPath(ROOT + "/bad", bytes("bad"));
                client.create().forPath(ROOT + "/good", bytes("good"));

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.created).contains(ROOT + "/good"));
                assertThat(view.created).doesNotContain(ROOT + "/bad");
                assertThat(view.handlerErrors).containsExactly("NODE_CREATED:" + ROOT + "/bad:create failure");
                assertThat(view.isHealthy()).isTrue();
            }
        }

        @Nested
        @DisplayName("is deleted")
        class DeletionEvents {

            @Test
            @DisplayName("the node is passed to handleDelete()")
            void testNoException() throws Exception {
                client.create().forPath(ROOT + "/a", bytes("a"));
                view = startCache();

                client.delete().forPath(ROOT + "/a");

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.deleted).containsExactly(ROOT + "/a"));
            }

            @Test
            @DisplayName("exceptions in handleDelete() are caught and later events are still handled")
            void testException() throws Exception {
                client.create().forPath(ROOT + "/bad", bytes("bad"));
                client.create().forPath(ROOT + "/good", bytes("good"));
                view = startCache();
                view.failOnDelete = ROOT + "/bad";

                client.delete().forPath(ROOT + "/bad");
                client.delete().forPath(ROOT + "/good");

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.deleted).contains(ROOT + "/good"));
                assertThat(view.deleted).doesNotContain(ROOT + "/bad");
                assertThat(view.handlerErrors).containsExactly("NODE_DELETED:" + ROOT + "/bad:delete failure");
                assertThat(view.isHealthy()).isTrue();
            }
        }

        @Nested
        @DisplayName("is changed")
        class ChangeEvents {

            @Test
            @DisplayName("the old and new node are passed to handleChange()")
            void testNoException() throws Exception {
                client.create().forPath(ROOT + "/a", bytes("old"));
                view = startCache();

                client.setData().forPath(ROOT + "/a", bytes("new"));

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.changed).containsExactly(ROOT + "/a:old->new"));
                assertThat(view.deleted).isEmpty();
            }

            @Test
            @DisplayName("exceptions in handleChange() are caught and later events are still handled")
            void testException() throws Exception {
                client.create().forPath(ROOT + "/bad", bytes("bad"));
                client.create().forPath(ROOT + "/good", bytes("good"));
                view = startCache();
                view.failOnChange = ROOT + "/bad";

                client.setData().forPath(ROOT + "/bad", bytes("bad2"));
                client.setData().forPath(ROOT + "/good", bytes("good2"));

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.changed).contains(ROOT + "/good:good->good2"));
                assertThat(view.changed).noneMatch(change -> change.startsWith(ROOT + "/bad"));
                assertThat(view.handlerErrors).containsExactly("NODE_CHANGED:" + ROOT + "/bad:change failure");
                assertThat(view.isHealthy()).isTrue();
            }
        }

        @Test
        @DisplayName("is the root node, it is not passed to a handler")
        void testRootNodeIgnored() {
            view = new TestZkMaterializedView(client, ALL_TYPES);
            CuratorCacheListener listener = view.getCuratorCacheListener(ALL_TYPES);
            ChildData root = new ChildData(ROOT, new Stat(), bytes("root"));

            listener.event(CuratorCacheListener.Type.NODE_CREATED, null, root);
            listener.event(CuratorCacheListener.Type.NODE_CHANGED, root, root);
            listener.event(CuratorCacheListener.Type.NODE_DELETED, root, null);

            assertThat(view.created).isEmpty();
            assertThat(view.changed).isEmpty();
            assertThat(view.deleted).isEmpty();
        }

        @Nested
        @DisplayName("handler throws")
        class HandlerErrors {

            @Test
            @DisplayName("onHandlerError() may rebuild the view, since it is called without holding the read lock")
            void testOnHandlerErrorCanRebuild() throws Exception {
                view = startCache();
                int rebuilds = view.rebuildCount.get();
                view.failOnCreate = ROOT + "/bad";
                view.onHandlerErrorHook = view::rebuild;

                client.create().forPath(ROOT + "/bad", bytes("bad"));

                // A rebuild under the read lock would deadlock the event thread, and the count would never change.
                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.rebuildCount.get()).isEqualTo(rebuilds + 1));
                assertThat(view.isHealthy()).isTrue();

                // Later events are still handled.
                client.create().forPath(ROOT + "/good", bytes("good"));
                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.created).contains(ROOT + "/good"));
            }

            @Test
            @DisplayName("an exception thrown by onHandlerError() is caught and later events are still handled")
            void testOnHandlerErrorThrows() throws Exception {
                view = startCache();
                view.failOnCreate = ROOT + "/bad";
                view.onHandlerErrorHook = () -> {
                    throw new IllegalStateException("onHandlerError failure");
                };

                client.create().forPath(ROOT + "/bad", bytes("bad"));
                client.create().forPath(ROOT + "/good", bytes("good"));

                Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.created).contains(ROOT + "/good"));
                assertThat(view.handlerErrors).hasSize(1);
                assertThat(view.isHealthy()).isTrue();
            }
        }
    }

    @Nested
    @DisplayName("For events of interest")
    class EventsOfInterest {

        @DisplayName("only events of the given type are passed to their handler when the type is")
        @ParameterizedTest(name = "{0}")
        @EnumSource(CuratorCacheListener.Type.class)
        void testSingleEventType(CuratorCacheListener.Type type) {
            view = new TestZkMaterializedView(client, EnumSet.of(type));

            fireAllNodeEvents(view.getCuratorCacheListener(EnumSet.of(type)));

            assertThat(view.created).hasSize(type == CuratorCacheListener.Type.NODE_CREATED ? 1 : 0);
            assertThat(view.changed).hasSize(type == CuratorCacheListener.Type.NODE_CHANGED ? 1 : 0);
            assertThat(view.deleted).hasSize(type == CuratorCacheListener.Type.NODE_DELETED ? 1 : 0);
        }

        @Test
        @DisplayName("all events are passed to their handlers when all types are given")
        void testAllEventTypes() {
            view = new TestZkMaterializedView(client, ALL_TYPES);

            fireAllNodeEvents(view.getCuratorCacheListener(ALL_TYPES));

            assertThat(view.created).containsExactly(ROOT + "/created");
            assertThat(view.changed).containsExactly(ROOT + "/changed:old->new");
            assertThat(view.deleted).containsExactly(ROOT + "/deleted");
        }

        @Test
        @DisplayName("no node events are handled, but initialization still triggers a rebuild when no types are given")
        void testNoEventTypes() {
            view = new TestZkMaterializedView(client, EnumSet.noneOf(CuratorCacheListener.Type.class));
            view.start();
            awaitHealthy(true);
            assertThat(view.rebuildCount.get()).isEqualTo(1);

            fireAllNodeEvents(view.getCuratorCacheListener(EnumSet.noneOf(CuratorCacheListener.Type.class)));

            assertThat(view.created).isEmpty();
            assertThat(view.changed).isEmpty();
            assertThat(view.deleted).isEmpty();
        }

        private void fireAllNodeEvents(CuratorCacheListener listener) {
            listener.event(CuratorCacheListener.Type.NODE_CREATED, null, new ChildData(ROOT + "/created", new Stat(), bytes("created")));
            listener.event(CuratorCacheListener.Type.NODE_CHANGED, new ChildData(ROOT + "/changed", new Stat(), bytes("old")),
                            new ChildData(ROOT + "/changed", new Stat(), bytes("new")));
            listener.event(CuratorCacheListener.Type.NODE_DELETED, new ChildData(ROOT + "/deleted", new Stat(), bytes("deleted")), null);
        }
    }

    @Nested
    @DisplayName("Rebuilds")
    class Rebuild {

        @Test
        @DisplayName("mark the view unhealthy after failure")
        void testFailedRebuildRethrowsAndMarksUnhealthy() {
            view = startCache();
            view.failOnRebuild = true;

            assertThatThrownBy(() -> view.rebuild()).isInstanceOf(IllegalStateException.class).hasMessage("rebuild failure");
            assertThat(view.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("mark the view healthy after success")
        void testSuccessfulRebuildRestoresHealth() {
            view = startCache();
            view.failOnRebuild = true;
            assertThatThrownBy(() -> view.rebuild()).isInstanceOf(IllegalStateException.class);
            assertThat(view.isHealthy()).isFalse();

            view.failOnRebuild = false;
            view.rebuild();
            assertThat(view.isHealthy()).isTrue();
        }

        @Test
        @DisplayName("blocks create events while a rebuild is in progress, and handles them upon completion")
        void testCreateEventsBlockDuringRebuild() throws Exception {
            view = startCache();

            CountDownLatch rebuildStarted = new CountDownLatch(1);
            CountDownLatch releaseRebuild = new CountDownLatch(1);
            view.onRebuild = () -> {
                rebuildStarted.countDown();
                try {
                    releaseRebuild.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };

            CompletableFuture<Void> rebuild = CompletableFuture.runAsync(view::rebuild);
            assertThat(rebuildStarted.await(10, TimeUnit.SECONDS)).isTrue();

            CuratorCacheListener listener = view.getCuratorCacheListener(ALL_TYPES);
            ChildData child = new ChildData(ROOT + "/blocked", new Stat(), bytes("blocked"));
            CompletableFuture<Void> create = CompletableFuture.runAsync(() -> listener.event(CuratorCacheListener.Type.NODE_CREATED, null, child));

            // The create event should not complete while the rebuild holds the write lock.
            assertThatThrownBy(() -> create.get(500, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
            assertThat(view.created).doesNotContain(ROOT + "/blocked");

            releaseRebuild.countDown();
            rebuild.get(10, TimeUnit.SECONDS);
            create.get(10, TimeUnit.SECONDS);
            assertThat(view.created).contains(ROOT + "/blocked");
            assertThat(view.isHealthy()).isTrue();
        }
    }

    @Nested
    @DisplayName("When the connection state changes")
    class ConnectionStateChanges {

        @Test
        @DisplayName("onConnectionStateChanged() is called after the view has handled the new state")
        void testOnConnectionStateChangedAfterBaseHandling() {
            view = startCache();
            AtomicReference<Boolean> healthyInHook = new AtomicReference<>();
            view.onConnectionStateHook = () -> healthyInHook.set(view.isHealthy());

            view.connectionStateListener().stateChanged(client, ConnectionState.SUSPENDED);

            assertThat(view.connectionStates).containsExactly(ConnectionState.SUSPENDED);
            assertThat(healthyInHook.get()).isFalse();
        }

        @Test
        @DisplayName("an exception thrown by onConnectionStateChanged() is caught")
        void testOnConnectionStateChangedThrows() {
            view = startCache();
            view.onConnectionStateHook = () -> {
                throw new IllegalStateException("onConnectionStateChanged failure");
            };

            view.connectionStateListener().stateChanged(client, ConnectionState.SUSPENDED);

            assertThat(view.connectionStates).containsExactly(ConnectionState.SUSPENDED);
            assertThat(view.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("onConnectionStateChanged() is not called once the view is closed")
        void testOnConnectionStateChangedNotCalledAfterClose() {
            view = startCache();
            view.close();

            view.connectionStateListener().stateChanged(client, ConnectionState.SUSPENDED);

            assertThat(view.connectionStates).isEmpty();
        }

        @Test
        @DisplayName("CONNECTED does not change health or trigger a rebuild")
        void testConnectedStateDoesNothing() {
            view = startCache();
            int rebuilds = view.rebuildCount.get();

            view.connectionStateListener().stateChanged(client, ConnectionState.CONNECTED);

            assertThat(view.isHealthy()).isTrue();
            assertThat(view.rebuildCount.get()).isEqualTo(rebuilds);
        }

        @Test
        @DisplayName("RECONNECTED replaces the curator cache, and the view stays unhealthy until it is rebuilt from the new cache")
        void testReconnectedReplacesCache() throws Exception {
            view = startCache();
            CuratorCache oldCache = view.currentCache();
            client.create().forPath(ROOT + "/node", bytes("node"));
            Awaitility.await().atMost(TIMEOUT).until(() -> oldCache.get(ROOT + "/node").isPresent());
            int rebuilds = view.rebuildCount.get();

            // Hold the rebuild triggered by the new cache.
            CountDownLatch rebuildStarted = new CountDownLatch(1);
            CountDownLatch releaseRebuild = new CountDownLatch(1);
            AtomicReference<CuratorCache> rebuiltFrom = new AtomicReference<>();
            view.onRebuild = () -> {
                rebuiltFrom.set(view.currentCache());
                rebuildStarted.countDown();
                try {
                    releaseRebuild.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            };

            view.connectionStateListener().stateChanged(client, ConnectionState.RECONNECTED);

            // The view is unhealthy as soon as the state changes, rather than rebuilt from the old cache.
            assertThat(view.isHealthy()).isFalse();
            assertThat(view.currentCache()).isNotSameAs(oldCache);

            // The rebuild happens once the new cache has loaded the node tree, and the view stays unhealthy until it completes.
            assertThat(rebuildStarted.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(rebuiltFrom.get()).isSameAs(view.currentCache());
            assertThat(view.currentCache().get(ROOT + "/node")).isPresent();
            assertThat(view.isHealthy()).isFalse();

            releaseRebuild.countDown();
            awaitHealthy(true);
            assertThat(view.rebuildCount.get()).isEqualTo(rebuilds + 1);
        }

        @Test
        @DisplayName("events already queued by a replaced curator cache are ignored")
        @SuppressWarnings("unchecked")
        void testEventsFromReplacedCacheIgnored() {
            view = startCache();
            CuratorCache oldCache = view.currentCache();

            view.connectionStateListener().stateChanged(client, ConnectionState.RECONNECTED);
            awaitHealthy(true);

            // Simulate an event that the old cache queued before it was closed.
            ChildData child = new ChildData(ROOT + "/stale", new Stat(), bytes("stale"));
            ((ListenerManager<CuratorCacheListener,CuratorCacheListener>) oldCache.listenable())
                            .forEach((listener) -> listener.event(CuratorCacheListener.Type.NODE_CREATED, null, child));

            assertThat(view.created).doesNotContain(ROOT + "/stale");
        }

        @Test
        @DisplayName("a rebuild while the connection is interrupted does not mark the view healthy")
        void testRebuildWhileInterruptedStaysUnhealthy() {
            view = startCache();
            int rebuilds = view.rebuildCount.get();

            view.connectionStateListener().stateChanged(client, ConnectionState.SUSPENDED);
            view.rebuild();

            assertThat(view.rebuildCount.get()).isEqualTo(rebuilds + 1);
            assertThat(view.isHealthy()).isFalse();
        }

        @DisplayName("marks the view unhealthy without a rebuild when the new state is")
        @ParameterizedTest(name = "{0}")
        @EnumSource(value = ConnectionState.class, names = {"SUSPENDED", "LOST", "READ_ONLY"})
        void testUnhealthyStates(ConnectionState state) {
            view = startCache();
            int rebuilds = view.rebuildCount.get();

            view.connectionStateListener().stateChanged(client, state);

            assertThat(view.isHealthy()).isFalse();
            assertThat(view.rebuildCount.get()).isEqualTo(rebuilds);
        }
    }

    @Test
    @DisplayName("Server restart marks the view unhealthy, then rebuilds it to a healthy state")
    void testServerRestartMarksUnhealthyThenRebuilds() throws Exception {
        view = startCache();
        int rebuilds = view.rebuildCount.get();

        AtomicReference<ConnectionState> lastState = new AtomicReference<>();
        ConnectionStateListener stateTracker = (c, newState) -> lastState.set(newState);
        client.getConnectionStateListenable().addListener(stateTracker);

        server.stop();
        awaitHealthy(false);

        server.restart();
        Awaitility.await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> {
            assertThat(lastState.get()).isEqualTo(ConnectionState.RECONNECTED);
            assertThat(view.isHealthy()).isTrue();
        });
        assertThat(view.rebuildCount.get()).isGreaterThan(rebuilds);
    }

    @Nested
    @DisplayName("Node accessors")
    class NodeAccessors {

        @Test
        @DisplayName("currentNodes() returns the nodes other than the root, and getNode() returns a node by path")
        void testCurrentNodesAndGetNode() throws Exception {
            client.create().forPath(ROOT + "/a", bytes("a"));
            client.create().forPath(ROOT + "/b", bytes("b"));
            view = startCache();

            assertThat(view.currentNodes().map(ChildData::getPath)).containsExactlyInAnyOrder(ROOT + "/a", ROOT + "/b");
            assertThat(view.getNode(ROOT + "/a")).isPresent();
            assertThat(view.getNode(ROOT + "/missing")).isEmpty();
        }

        @Test
        @DisplayName("currentNodes() and getNode() are empty before start(), so a rebuild does not fail")
        void testAccessorsBeforeStart() {
            view = new TestZkMaterializedView(client, ALL_TYPES);

            assertThat(view.currentNodes()).isEmpty();
            assertThat(view.getNode(ROOT)).isEmpty();
            view.rebuild();
            assertThat(view.rebuildCount.get()).isEqualTo(1);
            assertThat(view.isHealthy()).isFalse();
        }
    }

    @Nested
    @DisplayName("Method close()")
    class Close {

        @Test
        @DisplayName("marks the view unhealthy and no further events are handled")
        void testCloseMarksUnhealthy() throws Exception {
            view = startCache();

            view.close();
            assertThat(view.isHealthy()).isFalse();

            client.create().forPath(ROOT + "/afterClose", bytes("afterClose"));
            // Give any (unexpected) event time to arrive.
            Thread.sleep(500);
            assertThat(view.created).doesNotContain(ROOT + "/afterClose");
        }

        @Test
        @DisplayName("can be called more than once without error")
        void testCloseIsIdempotent() {
            view = startCache();
            view.close();
            view.close();
            assertThat(view.isHealthy()).isFalse();
        }

        @Test
        @DisplayName("removes the connection state listener, so a reconnect does not rebuild the view")
        void testCloseRemovesConnectionStateListener() throws Exception {
            view = startCache();
            view.close();
            int rebuilds = view.rebuildCount.get();

            restartServerAndAwaitReconnect();

            assertNoRebuildOrHealthChange(rebuilds);
        }

        @Test
        @DisplayName("can be called on a view that was never started")
        void testCloseBeforeStart() {
            view = new TestZkMaterializedView(client, ALL_TYPES);
            view.close();
            assertThat(view.isHealthy()).isFalse();
            assertThat(view.onCloseCount.get()).isEqualTo(1);
        }

        @Test
        @DisplayName("calls onClose() with the write lock held, after closing the cache")
        void testOnCloseCalledUnderWriteLock() {
            CuratorFramework mockClient = mock(CuratorFramework.class, RETURNS_DEEP_STUBS);
            when(mockClient.getZookeeperClient().isConnected()).thenReturn(true);
            MockCacheView mockView = new MockCacheView(mockClient);
            mockView.start();
            AtomicReference<Boolean> writeLocked = new AtomicReference<>();
            mockView.onCloseHook = () -> {
                writeLocked.set(((ReentrantReadWriteLock.WriteLock) mockView.writeLock()).isHeldByCurrentThread());
                verify(mockView.firstCache).close();
            };

            mockView.close();

            assertThat(mockView.onCloseCount.get()).isEqualTo(1);
            assertThat(writeLocked.get()).isTrue();
        }

        @Test
        @DisplayName("completes if onClose() throws")
        void testOnCloseFailure() throws Exception {
            view = startCache();
            view.onCloseHook = () -> {
                throw new IllegalStateException("onClose failure");
            };

            view.close();

            assertThat(view.onCloseCount.get()).isEqualTo(1);
            assertThat(view.isHealthy()).isFalse();
            int rebuilds = view.rebuildCount.get();
            restartServerAndAwaitReconnect();
            assertNoRebuildOrHealthChange(rebuilds);
        }

        @Test
        @DisplayName("makes later rebuilds a no-op")
        void testRebuildAfterCloseIsNoOp() {
            view = startCache();
            view.close();
            int rebuilds = view.rebuildCount.get();

            view.rebuild();

            assertThat(view.rebuildCount.get()).isEqualTo(rebuilds);
            assertThat(view.isHealthy()).isFalse();
        }

        @DisplayName("ignores a connection state event that was already being dispatched when the new state is")
        @ParameterizedTest(name = "{0}")
        @EnumSource(value = ConnectionState.class, names = {"RECONNECTED", "READ_ONLY"})
        void testInFlightConnectionEventAfterClose(ConnectionState state) {
            view = startCache();
            view.close();
            int rebuilds = view.rebuildCount.get();

            // Simulates Curator invoking the listener after close() removed it, e.g. mid-dispatch.
            view.connectionStateListener().stateChanged(client, state);

            assertThat(view.rebuildCount.get()).isEqualTo(rebuilds);
            assertThat(view.isHealthy()).isFalse();
        }
    }

    /**
     * Stop and restart the server, and wait until the client reports {@link ConnectionState#RECONNECTED}.
     */
    private void restartServerAndAwaitReconnect() throws Exception {
        AtomicReference<ConnectionState> lastState = new AtomicReference<>();
        ConnectionStateListener stateTracker = (c, newState) -> lastState.set(newState);
        client.getConnectionStateListenable().addListener(stateTracker);
        try {
            server.stop();
            Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> lastState.get() == ConnectionState.SUSPENDED);
            server.restart();
            Awaitility.await().atMost(Duration.ofSeconds(30)).until(() -> lastState.get() == ConnectionState.RECONNECTED);
        } finally {
            client.getConnectionStateListenable().removeListener(stateTracker);
        }
    }

    /**
     * Assert that the view stays unhealthy with the given rebuild count. Listener order is not guaranteed, so the view's own listener may still be running when
     * the state tracker sees an event; checking over a short period gives it time to (wrongly) act.
     */
    private void assertNoRebuildOrHealthChange(int expectedRebuilds) {
        Awaitility.await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).untilAsserted(() -> {
            assertThat(view.rebuildCount.get()).isEqualTo(expectedRebuilds);
            assertThat(view.isHealthy()).isFalse();
        });
    }

    /**
     * A view backed by a mock {@link CuratorCache}, so tests can stub failures and verify calls on it.
     */
    private static class MockCacheView extends ZkMaterializedView {

        /**
         * The cache returned by the first call to {@link #createCuratorCache(CuratorFramework)}, so tests can stub it before {@link #start()}.
         */
        final CuratorCache firstCache = newMockCache();
        final AtomicInteger createCount = new AtomicInteger();
        final AtomicInteger onCloseCount = new AtomicInteger();
        volatile boolean failOnCreate;
        volatile Runnable onCloseHook;

        MockCacheView(CuratorFramework client) {
            super(client, ROOT);
        }

        @Override
        protected CuratorCache createCuratorCache(CuratorFramework client) {
            if (failOnCreate) {
                throw new IllegalStateException("cache create failure");
            }
            return createCount.getAndIncrement() == 0 ? firstCache : newMockCache();
        }

        @Override
        protected void onClose() {
            onCloseCount.incrementAndGet();
            Runnable hook = onCloseHook;
            if (hook != null) {
                hook.run();
            }
        }

        @SuppressWarnings("unchecked")
        private static CuratorCache newMockCache() {
            CuratorCache cache = mock(CuratorCache.class);
            when(cache.listenable()).thenReturn(mock(Listenable.class));
            return cache;
        }

        @Override
        protected void rebuildLocalCaches() {}
    }

    private TestZkMaterializedView startCache() {
        TestZkMaterializedView newCache = new TestZkMaterializedView(client, ALL_TYPES);
        newCache.start();
        Awaitility.await().atMost(TIMEOUT).until(newCache::isHealthy);
        return newCache;
    }

    private void awaitHealthy(boolean healthy) {
        Awaitility.await().atMost(TIMEOUT).untilAsserted(() -> assertThat(view.isHealthy()).isEqualTo(healthy));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Simple {@link ZkMaterializedView} implementation that records the events it receives.
     */
    private static class TestZkMaterializedView extends ZkMaterializedView {

        final List<String> created = new CopyOnWriteArrayList<>();
        final List<String> deleted = new CopyOnWriteArrayList<>();
        final List<String> changed = new CopyOnWriteArrayList<>();
        final AtomicInteger rebuildCount = new AtomicInteger();

        volatile String failOnCreate;
        volatile String failOnDelete;
        volatile String failOnChange;
        volatile boolean failOnRebuild;
        volatile Runnable onRebuild;
        final AtomicInteger onCloseCount = new AtomicInteger();
        volatile Runnable onCloseHook;
        final List<String> handlerErrors = new CopyOnWriteArrayList<>();
        volatile Runnable onHandlerErrorHook;
        final List<ConnectionState> connectionStates = new CopyOnWriteArrayList<>();
        volatile Runnable onConnectionStateHook;

        TestZkMaterializedView(CuratorFramework client, Set<CuratorCacheListener.Type> eventsOfInterest) {
            this(client, eventsOfInterest, ROOT);
        }

        TestZkMaterializedView(CuratorFramework client, Set<CuratorCacheListener.Type> eventsOfInterest, String root) {
            super(client, root, eventsOfInterest);
        }

        @Override
        protected void onHandlerError(CuratorCacheListener.Type type, ChildData node, Exception exception) {
            handlerErrors.add(type + ":" + node.getPath() + ":" + exception.getMessage());
            Runnable hook = onHandlerErrorHook;
            if (hook != null) {
                hook.run();
            }
        }

        @Override
        protected void onConnectionStateChanged(ConnectionState newState) {
            connectionStates.add(newState);
            Runnable hook = onConnectionStateHook;
            if (hook != null) {
                hook.run();
            }
        }

        @Override
        protected void onClose() {
            onCloseCount.incrementAndGet();
            Runnable hook = onCloseHook;
            if (hook != null) {
                hook.run();
            }
        }

        @Override
        protected void handleCreate(ChildData childData) {
            if (childData.getPath().equals(failOnCreate)) {
                throw new IllegalStateException("create failure");
            }
            created.add(childData.getPath());
        }

        @Override
        protected void handleDelete(ChildData childData) {
            if (childData.getPath().equals(failOnDelete)) {
                throw new IllegalStateException("delete failure");
            }
            deleted.add(childData.getPath());
        }

        @Override
        protected void handleChange(ChildData oldChildData, ChildData newChildData) {
            if (newChildData.getPath().equals(failOnChange)) {
                throw new IllegalStateException("change failure");
            }
            changed.add(newChildData.getPath() + ":" + new String(oldChildData.getData(), StandardCharsets.UTF_8) + "->"
                            + new String(newChildData.getData(), StandardCharsets.UTF_8));
        }

        @Override
        protected void rebuildLocalCaches() {
            rebuildCount.incrementAndGet();
            Runnable hook = onRebuild;
            if (hook != null) {
                hook.run();
            }
            if (failOnRebuild) {
                throw new IllegalStateException("rebuild failure");
            }
        }
    }
}
