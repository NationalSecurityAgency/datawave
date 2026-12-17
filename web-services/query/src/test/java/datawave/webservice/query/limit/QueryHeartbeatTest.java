package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.recipes.nodes.PersistentNode;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.CreateMode;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class QueryHeartbeatTest {

    private TestingServer server;
    private CuratorFramework client;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        client = CuratorFrameworkFactory.newClient(server.getConnectString(), new RetryOneTime(10));
        client.start();
    }

    @AfterEach
    void tearDown() throws IOException {
        if (server != null) {
            server.close();
        }
        if (this.client != null) {
            this.client.close();
        }
    }

    /**
     * Verify that when {@link QueryHeartbeat#stop()} is called, that all underlying nodes are closed, and no exception occurs if a listener has not been added.
     */
    @Test
    void testStopWithNoListeners() throws Exception {
        QueryHeartbeat heartbeat = createHeartbeat();

        // Verify that all the nodes are started.
        assertNodesStarted(heartbeat);

        heartbeat.stop();

        // Verify that all the nodes were closed.
        assertNodesStopped(heartbeat);
    }

    /**
     * Verify that when {@link QueryHeartbeat#stop()} is called, that all underlying nodes are closed, and if a listener has been added, that the listener is
     * notified that the heartbeat stopped.
     */
    @Test
    void testStopWithListener() throws Exception {
        QueryHeartbeat heartbeat = createHeartbeat();

        // Create a mock listener.
        Consumer<String> listener = mock(Consumer.class);
        heartbeat.addListener(listener);

        // Verify that all the nodes are started.
        assertNodesStarted(heartbeat);

        heartbeat.stop();

        // Verify that all the nodes were closed.
        assertNodesStopped(heartbeat);

        verify(listener).accept("queryId");
        verifyNoMoreInteractions(listener);
    }

    /**
     * Verify that when a listener is removed via {@link QueryHeartbeat#removeListener(Consumer)}, it is correctly removed by identity.
     */
    @Test
    void testRemoveListener() throws Exception {
        QueryHeartbeat heartbeat = createHeartbeat();

        // Create a mock listener. Do not expect any calls to be made to the listener.
        Consumer<String> listener = mock(Consumer.class);

        // Add and remove the listener.
        heartbeat.addListener(listener);
        heartbeat.removeListener(listener);

        heartbeat.stop();

        verifyNoInteractions(listener);
    }

    /**
     * Verify that all listeners are removed via {@link QueryHeartbeat#clearListeners()}.
     */
    @Test
    void testClearListeners() throws Exception {
        QueryHeartbeat heartbeat = createHeartbeat();

        // Create several mock listeners. Do not expect any calls to be made to them.
        Consumer<String> listener1 = mock(Consumer.class);
        Consumer<String> listener2 = mock(Consumer.class);
        Consumer<String> listener3 = mock(Consumer.class);

        // Add the listeners.
        heartbeat.addListener(listener1);
        heartbeat.addListener(listener2);
        heartbeat.addListener(listener3);

        // Clear the listeners.
        heartbeat.clearListeners();

        heartbeat.stop();

        verifyNoInteractions(listener1, listener2, listener3);
    }

    /**
     * Verify that when {@link QueryHeartbeat#stopWithoutNotifyingListener()} is called, that all underlying nodes are closed, and no exception occurs if a
     * listener has not been set.
     */
    @Test
    void testStopWithoutNotifyingListenerWithNoListener() throws Exception {
        QueryHeartbeat heartbeat = createHeartbeat();

        // Verify that all the nodes are started.
        assertNodesStarted(heartbeat);

        heartbeat.stopWithoutNotifyingListener();

        // Verify that all the nodes were closed.
        assertNodesStopped(heartbeat);
    }

    /**
     * Verify that when {@link QueryHeartbeat#stop()} is called, that all underlying nodes are closed, and if a listener has been set, that the listener is not
     * notified that the heartbeat stopped.
     */
    @Test
    void testStopWithoutNotifyingListenerWithListener() throws Exception {
        QueryHeartbeat heartbeat = createHeartbeat();

        // Create a mock listener. Do not expect any calls to be made to the listener.
        Consumer<String> listener = mock(Consumer.class);
        heartbeat.addListener(listener);

        // Verify that all the nodes are started.
        assertNodesStarted(heartbeat);

        heartbeat.stopWithoutNotifyingListener();

        // Verify that all the nodes were closed.
        assertNodesStopped(heartbeat);

        verifyNoInteractions(listener);
    }

    /**
     * Verify that when {@link QueryHeartbeat#stopWithoutNotifyingListener()} is called before the node has been created, the node is still closed, so that it
     * cannot be created later.
     */
    @Test
    void testStopWithoutNotifyingListenerClosesNodeNotYetCreated() throws Exception {
        PersistentNode node = mock(PersistentNode.class);
        when(node.getActualPath()).thenReturn(null);
        QueryHeartbeat heartbeat = new QueryHeartbeat("queryId", node);

        heartbeat.stopWithoutNotifyingListener();

        verify(node).close();
        assertThat(heartbeat.isStopped()).isTrue();
    }

    /**
     * Verify that a heartbeat stopped while its node could not be created, because Zookeeper was unavailable, does not create the node once the client
     * reconnects.
     */
    @Test
    void testStoppedHeartbeatDoesNotCreateNodeAfterReconnect() throws Exception {
        client.blockUntilConnected(5, TimeUnit.SECONDS);
        AtomicReference<ConnectionState> lastState = new AtomicReference<>();
        client.getConnectionStateListenable().addListener((c, newState) -> lastState.set(newState));

        // Start the node while Zookeeper is unavailable, so that its initial create cannot complete.
        server.stop();
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> lastState.get() == ConnectionState.SUSPENDED);
        PersistentNode node = new PersistentNode(client, CreateMode.EPHEMERAL, false, "/path", new byte[0], false);
        node.start();
        QueryHeartbeat heartbeat = new QueryHeartbeat("queryId", node);
        assertThat(node.getActualPath()).isNull();

        heartbeat.stopWithoutNotifyingListener();

        // Once reconnected, the node is never created.
        server.restart();
        Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> lastState.get() == ConnectionState.RECONNECTED);
        Awaitility.await().during(1, TimeUnit.SECONDS).atMost(3, TimeUnit.SECONDS).until(() -> client.checkExists().forPath("/path") == null);
    }

    /**
     * Verify that {@link QueryHeartbeat#isStopped()} returns false for a non-stopped heartbeat, and true for a stopped heartbeat.
     */
    @Test
    void testIsStopped() throws InterruptedException, IOException {
        QueryHeartbeat heartbeat = createHeartbeat();

        Awaitility.await("Awaiting node creation").atMost(5, TimeUnit.SECONDS).until(() -> !heartbeat.isStopped());

        heartbeat.stop();

        assertThat(heartbeat.isStopped()).isTrue();
    }

    private QueryHeartbeat createHeartbeat() throws InterruptedException {
        PersistentNode node = new PersistentNode(client, CreateMode.EPHEMERAL, false, "/path", new byte[0], false);
        node.start();
        node.waitForInitialCreate(1, TimeUnit.SECONDS);
        return new QueryHeartbeat("queryId", node);
    }

    private void assertNodesStarted(QueryHeartbeat heartbeat) {
        assertThat(heartbeat.getNode().getActualPath()).isNotNull();
    }

    private void assertNodesStopped(QueryHeartbeat heartbeat) {
        assertThat(heartbeat.getNode().getActualPath()).isNull();
    }
}
