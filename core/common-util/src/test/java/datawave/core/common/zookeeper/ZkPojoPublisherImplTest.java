package datawave.core.common.zookeeper;

import static datawave.core.common.zookeeper.PublishCause.PATH_NODE_CREATED;
import static datawave.core.common.zookeeper.PublishCause.PATH_NODE_MODIFIED;
import static datawave.core.common.zookeeper.PublishCause.TRIGGER_NODE_CREATED;
import static datawave.core.common.zookeeper.PublishCause.TRIGGER_NODE_DELETED;
import static datawave.core.common.zookeeper.PublishCause.TRIGGER_NODE_MODIFIED;
import static datawave.core.common.zookeeper.PublishStatus.LISTENER_ERROR;
import static datawave.core.common.zookeeper.PublishStatus.LOAD_ERROR;
import static datawave.core.common.zookeeper.PublishStatus.SUCCESS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.InetAddress;
import java.net.MalformedURLException;
import java.net.ServerSocket;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.fasterxml.jackson.databind.json.JsonMapper;

public class ZkPojoPublisherImplTest {

    private static final String NAMESPACE = "pojoPublishers/TestPojo";

    private static final JsonMapper jsonMapper = new JsonMapper();

    private static String validJsonFile;
    private static String validXmlFile;
    private static String nonPojoFile;
    private static String unsupportedFormatFile;

    private ZkPojoPublisherImpl<TestPojo> publisher;
    private final List<TestPojo> pojos = new ArrayList<>();
    private TestingServer server;
    private CuratorFramework client;

    private static String latestAttemptNode;
    private static String lockNode;

    private Instant testStartTime;
    private PublishStatus expectedStatus;
    private PublishCause expectedPublishCause;
    private final List<ErrorAssertion> errorAssertions = new ArrayList<>();

    @BeforeAll
    static void beforeAll() throws Exception {
        String serverIpAddress = InetAddress.getLocalHost().getHostAddress();
        latestAttemptNode = "/attempts/" + serverIpAddress + "/latest";
        lockNode = "/attempts/" + serverIpAddress + "/lock";
        ClassLoader classLoader = ZkPojoPublisherImplTest.class.getClassLoader();

        validJsonFile = getAbsolutePath(classLoader, "zkPojoPublisher/valid.json");
        validXmlFile = getAbsolutePath(classLoader, "zkPojoPublisher/valid.xml");
        nonPojoFile = getAbsolutePath(classLoader, "zkPojoPublisher/non_test_pojo.json");
        unsupportedFormatFile = getAbsolutePath(classLoader, "zkPojoPublisher/unsupported_format.toml");
    }

    /**
     * Return the absolute path for the given file as resolved by the classloader.
     *
     * @param classLoader
     *            the classloader
     * @param relativePath
     *            the relative path
     * @return the absolute path
     * @throws URISyntaxException
     *             if the URL cannot be converted to a URI
     */
    private static String getAbsolutePath(ClassLoader classLoader, String relativePath) throws URISyntaxException {
        URL url = classLoader.getResource(relativePath);
        if (url != null) {
            return Paths.get(url.toURI()).toAbsolutePath().toString();
        } else {
            throw new NullPointerException("Null URL returned for relative path '" + relativePath);
        }
    }

    @BeforeEach
    void setUp() throws Exception {
        testStartTime = Instant.now();
        pojos.clear();
        publisher = null;
        server = new TestingServer();
        server.start();
        // @formatter:off
        client = CuratorFrameworkFactory.builder().namespace(NAMESPACE)
                .connectString(server.getConnectString())
                .sessionTimeoutMs(300000)
                .connectionTimeoutMs(60000)
                .retryPolicy(new RetryNTimes(10, 1000))
                .build();
        // @formatter:on
        client.start();
    }

    @AfterEach
    void tearDown() throws IOException {
        expectedStatus = null;
        expectedPublishCause = null;
        errorAssertions.clear();
        if (publisher != null) {
            publisher.shutdown();
        }
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @DisplayName("Throws an exception when the pojo class is null")
    @Test
    void testNullPojoClass() {
        assertThatThrownBy(() -> new ZkPojoPublisherImpl<>(null)).isInstanceOf(NullPointerException.class).hasMessage("pojo class must not be null");
    }

    @DisplayName("Method setup()")
    @Nested
    class SetupTests {

        @DisplayName("throws an exception when")
        @Nested
        class ExceptionTests {

            @DisplayName("the config is null")
            @Test
            void nullConfig() {
                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(NullPointerException.class)
                                .hasMessage("Pojo publisher configuration cannot be null");
            }

            @DisplayName("the namespace is null")
            @Test
            void nullNamespace() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Pojo publisher namespace cannot be null or blank");
            }

            @DisplayName("the namespace is blank")
            @Test
            void blankNamespace() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace("   ");

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Pojo publisher namespace cannot be null or blank");
            }

            @DisplayName("the Zookeeper client builder is null")
            @Test
            void nullZkClientBuilder() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(NullPointerException.class)
                                .hasMessage("Zookeeper client builder cannot be null");
            }

            @DisplayName("the Zookeeper client connect timeout is not greater than 0")
            @Test
            void invalidZkClientConnectTimeout() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setZkClientConnectTimeout(0);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Zookeeper client connect timeout must be greater than 0");
            }

            @DisplayName("the Zookeeper client connect timeout unit is null")
            @Test
            void nullZkClientConnectTimeoutUnit() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setZkClientConnectTimeoutUnit(null);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(NullPointerException.class)
                                .hasMessage("Zookeeper client connect timeout unit cannot be null");
            }

            @DisplayName("the Zookeeper cache initialization timeout is not greater than 0")
            @Test
            void invalidZkCacheInitializationTimeout() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setZkCacheInitializationTimeout(0);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Zookeeper cache initialization timeout must be greater than 0");
            }

            @DisplayName("the Zookeeper cache initialization timeout unit is null")
            @Test
            void nullZkCacheInitializationTimeoutUnit() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setZkCacheInitializationTimeoutUnit(null);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(NullPointerException.class)
                                .hasMessage("Zookeeper cache initialization timeout unit cannot be null");
            }

            @DisplayName("the namespace lock timeout is not greater than 0")
            @Test
            void invalidNamespaceLockTimeout() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setNamespaceLockTimeout(0);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Namespace lock timeout must be greater than 0");
            }

            @DisplayName("the namespace lock timeout unit is null")
            @Test
            void nullNamespaceLockTimeoutUnit() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setNamespaceLockTimeoutUnit(null);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(NullPointerException.class)
                                .hasMessage("Namespace lock timeout unit cannot be null");
            }

            @DisplayName("the namespace lock timeout is equal to the Zookeeper session timeout")
            @Test
            void namespaceLockTimeoutEqualToSessionTimeout() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()).setSessionTimeoutMs(30000));
                config.setNamespaceLockTimeout(30);
                config.setNamespaceLockTimeoutUnit(TimeUnit.SECONDS);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Namespace lock timeout must be greater than the Zookeeper session timeout of 30000 ms");
            }

            @DisplayName("the namespace lock timeout is less than the Zookeeper session timeout")
            @Test
            void namespaceLockTimeoutLessThanSessionTimeout() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setNamespaceLockTimeout(59);
                config.setNamespaceLockTimeoutUnit(TimeUnit.SECONDS);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Namespace lock timeout must be greater than the Zookeeper session timeout of 60000 ms");
            }

            @DisplayName("the Hadoop configuration URLs are malformed")
            @Test
            void malformedHdfsConfigUrls() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setHdfsConfigUrls("not a url");

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to load hadoop configurations from URLS 'not a url'").getCause().isInstanceOf(MalformedURLException.class);
            }

            @DisplayName("Zookeeper cannot be reached")
            @Test
            void unreachableZookeeper() throws Exception {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString("127.0.0.1:" + getUnusedPort()));
                config.setZkClientConnectTimeout(1);
                config.setZkClientConnectTimeoutUnit(TimeUnit.SECONDS);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize Zookeeper client").getCause().isInstanceOf(TimeoutException.class)
                                .hasMessage("Failed to connect to zookeeper within timeout of 1 SECONDS");
            }

            @DisplayName("the Zookeeper caches do not initialize within the timeout")
            @Test
            void cacheInitializationTimeout() throws Exception {
                // Use a client builder that captures the publisher's client, so that we can verify it is closed.
                AtomicReference<CuratorFramework> publisherClient = new AtomicReference<>();
                ZkClientBuilder clientBuilder = new ZkClientBuilder() {
                    @Override
                    public ZkClientBuilder duplicate() {
                        return this;
                    }

                    @Override
                    public CuratorFramework buildAndStart(int maxWaitTime, TimeUnit timeUnit) throws Exception {
                        CuratorFramework client = super.buildAndStart(maxWaitTime, timeUnit);
                        publisherClient.set(client);
                        return client;
                    }
                };
                clientBuilder.setNamespace(NAMESPACE).setConnectString(server.getConnectString());

                // Use a timeout too short for the caches to receive their initial data from Zookeeper.
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(clientBuilder);
                config.setZkCacheInitializationTimeout(1L);
                config.setZkCacheInitializationTimeoutUnit(TimeUnit.NANOSECONDS);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalStateException.class)
                                .hasMessage("Failed to initialize path and trigger caches within 1 NANOSECONDS");

                // Verify that the publisher's Zookeeper client was closed rather than leaked, releasing the namespace lock.
                assertThat(publisherClient.get()).isNotNull();
                assertEquals(CuratorFrameworkState.STOPPED, publisherClient.get().getState());
                assertNodeDoesNotExist(lockNode);
            }
        }

        @DisplayName("creates a Zookeeper client that uses the configured namespace rather than the client builder's namespace")
        @Test
        void usesConfiguredNamespace() throws Exception {
            // Set up the /path node beforehand under the configured namespace.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            // Create the publisher with a client builder that has a different namespace.
            ZkClientBuilder clientBuilder = new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString());
            createPublisher(config -> config.setZkClientBuilder(clientBuilder));

            // Trigger a reload under the configured namespace.
            createOrUpdateNode("/trigger", "");

            // Verify the publisher saw the trigger and read the /path node under the configured namespace.
            waitForConfigurationToBeSupplied();
            assertEquals(1, pojos.size());

            // Verify the latest attempt node was written under the configured namespace.
            waitForLatestAttemptNodeToBeCreated();
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(SUCCESS);
            assertLatestAttempt();

            // Verify nothing was written under the client builder's namespace.
            assertNull(client.usingNamespace(null).checkExists().forPath("/OTHER"));

            // Verify the configured client builder was not modified.
            assertEquals("OTHER", clientBuilder.getNamespace());
        }

        @DisplayName("can be called multiple times without publishing duplicate updates")
        @Test
        void multipleSetupCalls() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            // Create the publisher and call setup() a second time.
            createPublisher();
            publisher.setup();

            // Verify the listener registered by createPublisher() is still registered.
            assertThat(publisher.getListeners()).hasSize(1);

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // Wait for the pojo to be loaded.
            waitForConfigurationToBeSupplied();
            waitForLatestAttemptNodeToBeCreated();

            // Verify that the listener is supplied exactly one pojo, i.e. duplicate caches were not created.
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).until(() -> pojos.size() == 1);

            // Verify the latest attempt node was updated correctly.
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(SUCCESS);

            assertLatestAttempt();
        }

        @DisplayName("when it fails")
        @Nested
        class FailureTests {

            @DisplayName("clears listeners that were registered before setup() was called")
            @Test
            void clearsListenersRegisteredBeforeSetup() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace(NAMESPACE).setConnectString(server.getConnectString()));
                config.setHdfsConfigUrls("not a url");

                publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);

                // Register a listener before setup() is called.
                CloseableListener listener = publisher.createListener(pojos::add);
                assertThat(publisher.getListeners()).containsExactly(listener);

                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher");

                // Verify that the failed setup cleared the listener.
                assertThat(publisher.getListeners()).isEmpty();
            }

            @DisplayName("allows setup() to be called again with a valid configuration")
            @Test
            void setupAfterFailure() throws Exception {
                // Set up the /path node beforehand.
                createOrUpdateNode("/path", validJsonFile);
                createOrUpdateNode("/trigger", "changeme");

                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace(NAMESPACE).setConnectString(server.getConnectString()));
                config.setHdfsConfigUrls("not a url");

                publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher");

                // Fix the configuration and set up the publisher again.
                config.setHdfsConfigUrls(null);
                publisher.setup();
                publisher.createListener(pojos::add);

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();
                assertEquals(1, pojos.size());

                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(SUCCESS);

                assertLatestAttempt();
            }
        }
    }

    @DisplayName("The namespace lock")
    @Nested
    class NamespaceLockTests {

        @DisplayName("is held by the publisher's session after setup()")
        @Test
        void acquiredOnSetup() throws Exception {
            createPublisher();

            assertTrue(publisher.isLockHeld());
            assertLockOwnedBy(getZkClient(publisher));
        }

        @DisplayName("is released by shutdown()")
        @Test
        void releasedOnShutdown() throws Exception {
            createPublisher();

            publisher.shutdown();

            assertFalse(publisher.isLockHeld());
            assertNodeDoesNotExist(lockNode);
        }

        @DisplayName("causes setup() to fail if held by another publisher with the same namespace when the timeout is exceeded")
        @Test
        void setupFailsWhenHeldByOtherPublisher() throws Exception {
            createPublisher();

            ZkPojoPublisherImpl<TestPojo> other = newPublisher(NAMESPACE, 500, TimeUnit.MILLISECONDS);
            assertThatThrownBy(other::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalStateException.class)
                            .hasMessageContaining("Namespace " + NAMESPACE + " is in use by another publisher for this server");

            // Verify the first publisher still holds the lock.
            assertTrue(publisher.isLockHeld());
            assertLockOwnedBy(getZkClient(publisher));
        }

        @DisplayName("causes setup() to wait until the lock is released by another session")
        @Test
        void setupWaitsForRelease() throws Exception {
            // Hold the lock in another session, e.g. one left behind by a publisher that stopped without closing its client.
            CuratorFramework holder = newClient();
            try {
                holder.create().creatingParentContainersIfNeeded().withMode(CreateMode.EPHEMERAL).forPath(lockNode);

                CompletableFuture<Void> setup = CompletableFuture.runAsync(this::createPublisherWithLongTimeout);
                Thread.sleep(500);
                assertFalse(setup.isDone());

                // Ending the holder's session deletes the lock node, allowing setup to proceed.
                holder.close();
                setup.get(10, TimeUnit.SECONDS);
            } finally {
                holder.close();
            }

            assertTrue(publisher.isLockHeld());
            assertLockOwnedBy(getZkClient(publisher));
        }

        private void createPublisherWithLongTimeout() {
            createPublisher(config -> {
                config.getZkClientBuilder().setSessionTimeoutMs(5000);
                config.setNamespaceLockTimeout(10);
            });
        }

        @DisplayName("does not block publishers with a different namespace")
        @Test
        void differentNamespaceNotBlocked() throws Exception {
            createPublisher();

            ZkPojoPublisherImpl<TestPojo> other = newPublisher(NAMESPACE + "Other", 500, TimeUnit.MILLISECONDS);
            try {
                assertThatCode(other::setup).doesNotThrowAnyException();
                assertTrue(other.isLockHeld());
                assertTrue(publisher.isLockHeld());
            } finally {
                other.shutdown();
            }
        }

        @DisplayName("is re-acquired after the publisher's session expires")
        @Test
        void reacquiredAfterSessionExpires() throws Exception {
            createPublisher();
            CuratorFramework publisherClient = getZkClient(publisher);
            ZooKeeper publisherZk = publisherClient.getZookeeperClient().getZooKeeper();
            long originalSessionId = publisherZk.getSessionId();

            // Expire the publisher's session on the server by connecting another handle for the same session, and closing it.
            CountDownLatch connected = new CountDownLatch(1);
            ZooKeeper sessionKiller = new ZooKeeper(server.getConnectString(), 10000, event -> {
                if (event.getState() == Watcher.Event.KeeperState.SyncConnected) {
                    connected.countDown();
                }
            }, originalSessionId, publisherZk.getSessionPasswd());
            assertTrue(connected.await(10, TimeUnit.SECONDS));
            sessionKiller.close();

            // Wait for the publisher to reconnect with a new session and re-acquire the lock.
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> {
                Stat stat = client.checkExists().forPath(lockNode);
                return publisher.isLockHeld() && stat != null && stat.getEphemeralOwner() != originalSessionId;
            });
            assertLockOwnedBy(publisherClient);

            // Verify reloads still work.
            createOrUpdateNode("/path", validJsonFile);
            waitForConfigurationToBeSupplied();
        }

        @DisplayName("causes reloads to be skipped while held by another session, and is re-acquired by a reload once released")
        @Test
        void reloadsSkippedWhileHeldByOtherSession() throws Exception {
            createPublisher();
            createOrUpdateNode("/path", validJsonFile);
            waitForConfigurationToBeSupplied();
            client.delete().forPath(latestAttemptNode);
            pojos.clear();

            // Simulate another session taking the lock after the publisher's session was lost.
            client.delete().forPath(lockNode);
            client.create().withMode(CreateMode.EPHEMERAL).forPath(lockNode);
            getLockHeld(publisher).set(false);

            publisher.reloadAndPublish(TRIGGER_NODE_MODIFIED);

            assertThat(pojos).isEmpty();
            assertNodeDoesNotExist(latestAttemptNode);
            assertFalse(publisher.isLockHeld());

            // Release the other session's lock, and verify the next reload re-acquires it.
            client.delete().forPath(lockNode);

            publisher.reloadAndPublish(TRIGGER_NODE_MODIFIED);

            assertThat(pojos).hasSize(1);
            assertTrue(publisher.isLockHeld());
            assertLockOwnedBy(getZkClient(publisher));
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(SUCCESS);
            assertLatestAttempt();
        }

        private ZkPojoPublisherImpl<TestPojo> newPublisher(String namespace, long lockTimeout, TimeUnit lockTimeoutUnit) {
            ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
            config.setNamespace(namespace);
            // Use a session timeout shorter than the lock timeout, as required by the publisher.
            config.setZkClientBuilder(new ZkClientBuilder().setConnectString(server.getConnectString()).setSessionTimeoutMs(100));
            config.setNamespaceLockTimeout(lockTimeout);
            config.setNamespaceLockTimeoutUnit(lockTimeoutUnit);
            ZkPojoPublisherImpl<TestPojo> newPublisher = new ZkPojoPublisherImpl<>(TestPojo.class);
            newPublisher.setConfiguration(config);
            return newPublisher;
        }

        private CuratorFramework newClient() throws InterruptedException {
            CuratorFramework newClient = CuratorFrameworkFactory.builder().namespace(NAMESPACE).connectString(server.getConnectString())
                            .retryPolicy(new RetryNTimes(10, 1000)).build();
            newClient.start();
            newClient.blockUntilConnected(10, TimeUnit.SECONDS);
            return newClient;
        }

        private void assertLockOwnedBy(CuratorFramework owner) throws Exception {
            Stat stat = client.checkExists().forPath(lockNode);
            assertThat(stat).isNotNull();
            assertEquals(owner.getZookeeperClient().getZooKeeper().getSessionId(), stat.getEphemeralOwner());
        }
    }

    @DisplayName("Method shutdown()")
    @Nested
    class ShutdownTests {

        @DisplayName("stops publishing updates")
        @Test
        void stopsPublishing() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            createPublisher();
            publisher.shutdown();

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // Verify a pojo is never supplied to the listener.
            waitToCheckConfigurationIsNotSupplied();

            // Verify that no reload was attempted.
            assertNodeDoesNotExist(latestAttemptNode);
        }

        @DisplayName("clears registered listeners")
        @Test
        void clearsListeners() {
            createPublisher();
            publisher.createListener(pojos::add);
            assertThat(publisher.getListeners()).hasSize(2);

            publisher.shutdown();

            assertThat(publisher.getListeners()).isEmpty();
        }

        @DisplayName("can be called before setup()")
        @Test
        void shutdownBeforeSetup() {
            ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
            assertThatCode(publisher::shutdown).doesNotThrowAnyException();
        }

        @DisplayName("can be called multiple times")
        @Test
        void multipleShutdownCalls() {
            createPublisher();
            publisher.shutdown();
            assertThatCode(publisher::shutdown).doesNotThrowAnyException();
        }

        @DisplayName("allows the publisher to be set up again")
        @Test
        void setupAfterShutdown() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            createPublisher();
            publisher.shutdown();

            // Set up the publisher again and register a new listener, since shutdown() cleared the previous one.
            publisher.setup();
            publisher.createListener(pojos::add);

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // Wait for the pojo to be loaded.
            waitForConfigurationToBeSupplied();
            assertEquals(1, pojos.size());

            waitForLatestAttemptNodeToBeCreated();

            // Verify the latest attempt node was updated correctly.
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(SUCCESS);

            assertLatestAttempt();
        }
    }

    @DisplayName("A pojo update")
    @Nested
    class PublishTests {

        @DisplayName("is published when")
        @Nested
        class HappyPaths {

            @DisplayName("the filepath has leading and trailing whitespace")
            @Test
            void filepathWithWhitespace() throws Exception {
                // Set up the /path node beforehand with a filepath surrounded by whitespace.
                createOrUpdateNode("/path", "  \t" + validJsonFile + " \n");
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher();

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();

                // Verify that a single pojo was supplied to the listener.
                assertEquals(1, pojos.size());

                // Wait for the attempt time node to be created. This is updated after all listeners have been supplied the pojo.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(SUCCESS);

                assertLatestAttempt();
            }

            @DisplayName("triggered by")
            @Nested
            class TriggerTests {

                @DisplayName("the creation of the node /trigger")
                @Test
                void triggerNodeCreation() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", validJsonFile);

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Wait for the pojo to be loaded.
                    waitForConfigurationToBeSupplied();

                    // Verify that a single pojo was supplied to the listener.
                    assertEquals(1, pojos.size());

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_CREATED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }

                @DisplayName("the deletion of the node /trigger")
                @Test
                void triggerNodeDeletion() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", validJsonFile);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    client.delete().forPath("/trigger");

                    // Wait for the pojo to be loaded.
                    waitForConfigurationToBeSupplied();

                    // Verify that a single pojo was supplied to the listener.
                    assertEquals(1, pojos.size());

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_DELETED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }

                @DisplayName("the creation of the node /path with non-empty data")
                @Test
                void pathNodeCreationWithNonEmptyData() throws Exception {
                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Create the /path node.
                    createOrUpdateNode("/path", validJsonFile);

                    // Wait for the pojo to be loaded.
                    waitForConfigurationToBeSupplied();

                    // Verify that a single pojo was supplied to the listener.
                    assertEquals(1, pojos.size());

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(PATH_NODE_CREATED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }

                @DisplayName("the modification of the node /path with non-empty data")
                @Test
                void pathNodeModificationWithNonEmptyData() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", validJsonFile);

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Modify the /path node.
                    createOrUpdateNode("/path", validXmlFile);

                    // Wait for the pojo to be loaded.
                    waitForConfigurationToBeSupplied();

                    // Verify that a single pojo was supplied to the listener.
                    assertEquals(1, pojos.size());

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(PATH_NODE_MODIFIED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }
            }

            @DisplayName("multiple listeners are registered")
            @Test
            void multipleListeners() throws Exception {
                // Set up the /path node beforehand.
                createOrUpdateNode("/path", validJsonFile);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher();

                // Register additional listeners.
                List<TestPojo> secondListenerPojos = new CopyOnWriteArrayList<>();
                List<TestPojo> thirdListenerPojos = new CopyOnWriteArrayList<>();
                publisher.createListener(secondListenerPojos::add);
                publisher.createListener(thirdListenerPojos::add);

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();

                // Wait for the attempt time node to be created. This is updated after all listeners have been supplied the pojo.
                waitForLatestAttemptNodeToBeCreated();

                // Verify that each listener was supplied the same single pojo.
                assertEquals(1, pojos.size());
                assertThat(secondListenerPojos).hasSize(1);
                assertThat(thirdListenerPojos).hasSize(1);
                assertSame(pojos.get(0), secondListenerPojos.get(0));
                assertSame(pojos.get(0), thirdListenerPojos.get(0));

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(SUCCESS);

                assertLatestAttempt();
            }
        }

        @DisplayName("is not published when")
        @Nested
        class UnhappyPaths {

            @DisplayName("triggered by")
            @Nested
            class TriggerTests {

                @DisplayName("the creation of the node /path with empty data")
                @Test
                void pathNodeCreationWithEmptyData() throws Exception {
                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Create the /path node.
                    createOrUpdateNode("/path", "");

                    // Verify a pojo is never supplied to the listener.
                    assertThrows(Exception.class, () -> Awaitility.await().atMost(1, TimeUnit.SECONDS).until(() -> !pojos.isEmpty()));

                    // Verify the latest attempt node is never created.
                    assertNodeDoesNotExist(latestAttemptNode);
                }

                @DisplayName("the modification of the node /path with empty data")
                @Test
                void pathNodeModificationWithEmptyData() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", validJsonFile);

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Modify the /path node.
                    createOrUpdateNode("/path", "");

                    // Verify a pojo is never supplied to the listener.
                    assertThrows(Exception.class, () -> Awaitility.await().atMost(1, TimeUnit.SECONDS).until(() -> !pojos.isEmpty()));

                    // Verify the latest attempt node is never created.
                    assertNodeDoesNotExist(latestAttemptNode);
                }
            }

            @DisplayName("the node /path")
            @Nested
            class PathNodeConditionTests {

                @DisplayName("does not exist")
                @Test
                void testNonExistentPathNode() throws Exception {
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that
                    // we can verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("Node does not exist: /path");

                    assertLatestAttempt();
                }

                @DisplayName("has an empty filepath")
                @Test
                void testPathNodeWithEmptyFilepath() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", null);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("Blank filepath set in data for node /path");

                    assertLatestAttempt();
                }

                @DisplayName("has a blank filepath")
                @Test
                void testPathNodeWithBlankFilepath() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", "   ");
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("Blank filepath set in data for node /path");

                    assertLatestAttempt();
                }

                @DisplayName("has a filepath with an invalid URI scheme")
                @Test
                void testFileWithInvalidURIScheme() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", "ftp://i/do/not/exist");
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("Failed to read contents from file ftp://i/do/not/exist: Unsupported URI scheme: ftp",
                                    "java.io.IOException: Unsupported URI scheme: ftp");

                    assertLatestAttempt();
                }

                @DisplayName("has a filepath that points to a file that does not exist")
                @Test
                void testNonExistentFile() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", "i/do/not/exist");
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("File not found: i/do/not/exist", "java.nio.file.NoSuchFileException: i/do/not/exist");

                    assertLatestAttempt();
                }

                @DisplayName("has a filepath with unsupported syntax")
                @Test
                void testUnsupportedSyntax() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", unsupportedFormatFile);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("File " + unsupportedFormatFile + " must be XML, JSON, or YAML");

                    assertLatestAttempt();
                }

                @DisplayName("has a filepath to a file that cannot be deserialized as an instance of the POJO type")
                @Test
                void testNonPojoFile() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", nonPojoFile);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator
                    // that we can
                    // verify the attempt nodes.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("Failed to deserialize file to a datawave.core.common.zookeeper.ZkPojoPublisherImplTest$TestPojo",
                                    "com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException: Unrecognized field \"otherProperty\"");

                    assertLatestAttempt();
                }
            }

            @DisplayName("the listener")
            @Nested
            class ListenerConditionTests {

                @DisplayName("has been closed")
                @Test
                void closedListener() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", validJsonFile);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Create and close a listener.
                    List<TestPojo> closedListenerPojos = new CopyOnWriteArrayList<>();
                    CloseableListener closedListener = publisher.createListener(closedListenerPojos::add);
                    closedListener.close();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Wait for the pojo to be supplied to the open listener registered by createPublisher().
                    waitForConfigurationToBeSupplied();
                    assertEquals(1, pojos.size());

                    // Wait for the attempt time node to be created. This is updated after all listeners have been supplied the pojo.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that the closed listener was removed and was not supplied the pojo.
                    assertThat(publisher.getListeners()).doesNotContain(closedListener);
                    assertThat(closedListenerPojos).isEmpty();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }
            }
        }

        @DisplayName("attempt overwrites the attempt recorded by the previous reload")
        @Test
        void testSubsequentAttemptOverwritesLatestAttempt() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            // Create the publisher and start listening for trigger events.
            createPublisher();

            // Trigger a successful reload and wait for its attempt to be recorded.
            createOrUpdateNode("/trigger", "");
            waitForConfigurationToBeSupplied();
            waitForLatestAttemptNodeToBeCreated();
            assertEquals(TRIGGER_NODE_MODIFIED, getAttempt().getCause());
            assertEquals(SUCCESS, getAttempt().getStatus());

            // Trigger a failed reload by pointing the /path node at a file that does not exist.
            createOrUpdateNode("/path", "i/do/not/exist");

            // Wait for the second attempt to be recorded.
            try {
                Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> getAttempt().getCause() == PATH_NODE_MODIFIED);
            } catch (Exception e) {
                fail("Timeout exceeded while waiting for the second attempt to be recorded: " + e.getMessage());
            }

            // Verify that only the first reload supplied a pojo.
            assertEquals(1, pojos.size());

            // Verify the existing latest attempt node was updated in place rather than recreated.
            assertEquals(1, client.checkExists().forPath(latestAttemptNode).getVersion());

            // Verify the latest attempt node reflects only the second attempt.
            expectCause(PATH_NODE_MODIFIED);
            expectStatus(LOAD_ERROR);
            expectError("File not found: i/do/not/exist", "java.nio.file.NoSuchFileException: i/do/not/exist");

            assertLatestAttempt();
        }

        @DisplayName("continues to be handled after a reload fails to record its attempt")
        @Test
        void testFailureToRecordAttempt() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            // Create the latest attempt node as read-only, so the publisher will fail to update it.
            client.create().creatingParentsIfNeeded().withACL(ZooDefs.Ids.READ_ACL_UNSAFE).forPath(latestAttemptNode);

            // Create the publisher and start listening for trigger events.
            createPublisher();

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // The failed reload must log its exception rather than throw it from the publish executor's thread. Awaitility fails on uncaught exceptions
            // from any thread by default, so the waits below will also fail if the exception escapes.

            // Verify that the pojo is still supplied to the listener, since listeners are supplied the pojo before the attempt is recorded.
            waitForConfigurationToBeSupplied();
            assertEquals(1, pojos.size());

            // Verify the latest attempt node is never updated.
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS)
                            .until(() -> client.checkExists().forPath(latestAttemptNode).getVersion() == 0);

            // Remove the read-only node so that the next attempt can be recorded, and trigger another reload.
            client.delete().forPath(latestAttemptNode);
            createOrUpdateNode("/trigger", "again");

            // Verify the publisher handled the new trigger after the previous reload failed.
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> pojos.size() == 2);
            waitForLatestAttemptNodeToBeCreated();

            // Verify the latest attempt node was updated correctly.
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(SUCCESS);

            assertLatestAttempt();
        }

        @DisplayName("records exceptions thrown by listeners to the attempt node")
        @Test
        void testExceptionsThrownByListeners() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            // Create the publisher and start listening for trigger events.
            createPublisher();

            // Add listeners to the publisher that will throw a variety of exceptions.
            publisher.createListener(pojo -> {
                throw new NullPointerException("Something bad happened!");
            });
            publisher.createListener(pojo -> {
                throw new IllegalArgumentException("I don't like this pojo.");
            });
            publisher.createListener(pojo -> {
                throw new UnsupportedOperationException("Why do I even exist?");
            });

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // Wait for the pojo to be loaded.
            waitForConfigurationToBeSupplied();

            // Verify that a single pojo was supplied to the listener that does not throw an exception.
            assertEquals(1, pojos.size());

            // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator that we
            // can
            // verify the attempt nodes.
            waitForLatestAttemptNodeToBeCreated();

            // Verify the latest attempt node was updated correctly.
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(LISTENER_ERROR);
            expectError("Exception thrown by listener datawave.core.common.zookeeper.ZkPojoPublisherImpl$ZkPojoListener",
                            "java.lang.NullPointerException: Something bad happened!");
            expectError("Exception thrown by listener datawave.core.common.zookeeper.ZkPojoPublisherImpl$ZkPojoListener",
                            "java.lang.IllegalArgumentException: I don't like this pojo.");
            expectError("Exception thrown by listener datawave.core.common.zookeeper.ZkPojoPublisherImpl$ZkPojoListener",
                            "java.lang.UnsupportedOperationException: Why do I even exist?");

            assertLatestAttempt();
        }
    }

    @DisplayName("Method CloseableListener.close()")
    @Nested
    class CloseListenerTests {

        @DisplayName("removes only the closed listener")
        @Test
        void removesOnlyClosedListener() {
            createPublisher();

            CloseableListener toClose = publisher.createListener(pojos::add);
            CloseableListener toKeep = publisher.createListener(pojos::add);
            assertThat(publisher.getListeners()).hasSize(3).contains(toClose, toKeep);

            toClose.close();

            // Verify that the closed listener was removed and the others, including the one registered by createPublisher(), remain open.
            assertTrue(toClose.isClosed());
            assertThat(publisher.getListeners()).hasSize(2).contains(toKeep).doesNotContain(toClose).allMatch(listener -> !listener.isClosed());
        }

        @DisplayName("can be called more than once")
        @Test
        void closeTwice() {
            createPublisher();

            CloseableListener listener = publisher.createListener(pojos::add);
            listener.close();
            listener.close();

            assertTrue(listener.isClosed());
            assertThat(publisher.getListeners()).hasSize(1).doesNotContain(listener);
        }
    }

    @DisplayName("The Zookeeper connection state")
    @Nested
    class ConnectionStateTests {

        @DisplayName("is connected after setup()")
        @Test
        void connectedAfterSetup() {
            createPublisher();
            assertTrue(publisher.getZkConnected());
        }

        @DisplayName("is not connected after shutdown()")
        @Test
        void notConnectedAfterShutdown() {
            createPublisher();
            publisher.shutdown();
            assertFalse(publisher.getZkConnected());
        }

        @DisplayName("tracks when Zookeeper becomes unreachable and reachable again")
        @Test
        void tracksConnectionLossAndReconnection() throws Exception {
            createPublisher();

            // Stop Zookeeper and verify the publisher detects that it is no longer connected.
            server.stop();
            waitForConnectionState(false);

            // Restart Zookeeper and verify the publisher detects that it is connected again.
            server.restart();
            waitForConnectionState(true);
        }

        @DisplayName("causes reloads to be skipped without blocking while not connected")
        @Test
        void skipsReloadWhileNotConnected() throws Exception {
            // Set up the /path node beforehand so that a reload would succeed if attempted.
            createOrUpdateNode("/path", validJsonFile);

            createPublisher();

            // Stop Zookeeper and wait for the publisher to detect it.
            server.stop();
            waitForConnectionState(false);

            // Verify that a reload returns promptly. If attempted, the reload would block on Zookeeper operations until the client's connection timeout of 60
            // seconds and its retries were exhausted.
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> publisher.reloadAndPublish(TRIGGER_NODE_MODIFIED));
            assertTrue(pojos.isEmpty());

            // Restart Zookeeper and verify that the skipped reload did not record an attempt.
            server.restart();
            waitForConnectionState(true);
            assertNodeDoesNotExist(latestAttemptNode);
        }

        @DisplayName("allows pojo updates to be published again after reconnecting")
        @Test
        void publishesAfterReconnecting() throws Exception {
            // Set up the /path node beforehand.
            createOrUpdateNode("/path", validJsonFile);
            createOrUpdateNode("/trigger", "changeme");

            createPublisher();

            // Stop and restart Zookeeper, waiting for the publisher to detect each change.
            server.stop();
            waitForConnectionState(false);
            server.restart();
            waitForConnectionState(true);

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // Wait for the pojo to be loaded.
            waitForConfigurationToBeSupplied();
            assertEquals(1, pojos.size());

            // Wait for the attempt time node to be created. This is updated after all listeners have been supplied the pojo.
            waitForLatestAttemptNodeToBeCreated();

            // Verify the latest attempt node was updated correctly.
            expectCause(TRIGGER_NODE_MODIFIED);
            expectStatus(SUCCESS);

            assertLatestAttempt();
        }

        /**
         * Wait with a timeout until the publisher reports the given connection state.
         */
        private void waitForConnectionState(boolean connected) {
            try {
                Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> publisher.getZkConnected() == connected);
            } catch (Exception e) {
                fail("Timeout exceeded while waiting for the publisher's connected state to be " + connected + ": " + e.getMessage());
            }
        }
    }

    @DisplayName("Class PublishAttempt")
    @Nested
    class PublishAttemptTests {

        // @formatter:off
        private static final String ATTEMPT_JSON = "{"
                        + "\"timestamp\":1786412869000,"
                        + "\"cause\":\"PATH_NODE_MODIFIED\","
                        + "\"status\":\"LOAD_ERROR\","
                        + "\"errors\":[{"
                        + "\"message\":\"File not found: i/do/not/exist\","
                        + "\"stacktrace\":\"java.nio.file.NoSuchFileException: i/do/not/exist\""
                        + "}]"
                        + "}";
        // @formatter:on

        private final PublishAttempt attempt = new PublishAttempt(1786412869000L, PATH_NODE_MODIFIED, LOAD_ERROR,
                        List.of(new PublishError("File not found: i/do/not/exist", "java.nio.file.NoSuchFileException: i/do/not/exist")));

        @DisplayName("serializes to the documented JSON format")
        @Test
        void serialize() throws Exception {
            String json = jsonMapper.writeValueAsString(attempt);
            assertEquals(jsonMapper.readTree(ATTEMPT_JSON), jsonMapper.readTree(json));
        }

        @DisplayName("deserializes from the documented JSON format")
        @Test
        void deserialize() throws Exception {
            assertEquals(attempt, jsonMapper.readValue(ATTEMPT_JSON, PublishAttempt.class));
        }

        @DisplayName("is unchanged after serializing and deserializing")
        @ParameterizedTest(name = "with status {2}")
        @MethodSource("datawave.core.common.zookeeper.ZkPojoPublisherImplTest#publishAttempts")
        void roundTrip(long timestamp, PublishCause publishCause, PublishStatus status, List<PublishError> errors) throws Exception {
            PublishAttempt original = new PublishAttempt(timestamp, publishCause, status, errors);
            byte[] json = jsonMapper.writeValueAsBytes(original);
            assertEquals(original, jsonMapper.readValue(json, PublishAttempt.class));
        }
    }

    static Stream<Arguments> publishAttempts() {
        // @formatter:off
        return Stream.of(
                        Arguments.of(1786412869000L, TRIGGER_NODE_CREATED, SUCCESS, List.of()),
                        Arguments.of(1786412869001L, PATH_NODE_CREATED, LOAD_ERROR, List.of(PublishError.of("Node does not exist: /path"))),
                        Arguments.of(1786412869002L, TRIGGER_NODE_DELETED, LISTENER_ERROR, List.of(
                                        PublishError.of("Exception thrown by listener A", new NullPointerException("Something bad happened!")),
                                        PublishError.of("Exception thrown by listener B", new IllegalArgumentException("I don't like this pojo.")))));
        // @formatter:on
    }

    /**
     * Wait with a timeout until we
     */
    private void waitForConfigurationToBeSupplied() {
        try {
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> !pojos.isEmpty());
        } catch (Exception e) {
            fail("Timeout exceeded while waiting for config to be loaded: " + e.getMessage());
        }
    }

    /**
     * Wait a length of time and fail if we are supplied a pojo in that time period. If this check fails sometimes, increase the timeout.
     */
    private void waitToCheckConfigurationIsNotSupplied() {
        assertThrows(Exception.class, () -> Awaitility.await().atMost(2, TimeUnit.SECONDS).until(() -> !pojos.isEmpty()),
                        "Expected pojo to never be supplied to listener");
    }

    /**
     * Wait with a timeout until we know the node {@code attempts/<serverIpAddress>/latest} exists.
     */
    private void waitForLatestAttemptNodeToBeCreated() {
        try {
            Awaitility.await().atMost(4, TimeUnit.SECONDS).until(() -> client.checkExists().forPath(latestAttemptNode) != null);
        } catch (Exception e) {
            fail("Timeout exceeded while waiting for node " + latestAttemptNode + " to be created: " + e.getMessage());
        }
    }

    private void expectStatus(PublishStatus status) {
        this.expectedStatus = status;
    }

    private void expectCause(PublishCause publishCause) {
        this.expectedPublishCause = publishCause;
    }

    private void expectError(String message) {
        this.errorAssertions.add(new ErrorAssertion(message));
    }

    private void expectError(String message, String stacktraceStart) {
        this.errorAssertions.add(new ErrorAssertion(message, stacktraceStart));
    }

    private void assertLatestAttempt() throws Exception {
        PublishAttempt actual = getAttempt();
        assertEquals(expectedPublishCause, actual.getCause());
        assertEquals(expectedStatus, actual.getStatus());
        assertThat(testStartTime.toEpochMilli()).isLessThanOrEqualTo(actual.getTimestamp());

        List<PublishError> actualErrors = actual.getErrors();
        assertThat(actualErrors).hasSize(errorAssertions.size());
        for (int i = 0; i < errorAssertions.size(); i++) {
            errorAssertions.get(i).assertMatches(actualErrors.get(i));
        }
    }

    private PublishAttempt getAttempt() throws Exception {
        Stat stat = client.checkExists().forPath(latestAttemptNode);
        if (stat == null) {
            fail("Expected node " + latestAttemptNode + " to exist");
        }
        byte[] data = client.getData().forPath(latestAttemptNode);
        return jsonMapper.readValue(data, PublishAttempt.class);
    }

    private void assertNodeDoesNotExist(String path) throws Exception {
        assertNull(client.checkExists().forPath(path));
    }

    private void createPublisher() {
        createPublisher(config -> {});
    }

    private void createPublisher(Consumer<ZkPojoPublisherConfiguration> configModifier) {
        ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
        config.setNamespace(NAMESPACE);
        config.setZkClientBuilder(new ZkClientBuilder().setNamespace(NAMESPACE).setConnectString(server.getConnectString()));
        config.setHdfsConfigUrls(null);
        configModifier.accept(config);

        publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
        publisher.setConfiguration(config);
        publisher.setup();
        publisher.createListener(pojos::add);
    }

    /**
     * Return a port that nothing is currently listening on.
     */
    private static int getUnusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static CuratorFramework getZkClient(ZkPojoPublisherImpl<?> publisher) throws Exception {
        Field field = ZkPojoPublisherImpl.class.getDeclaredField("zkClient");
        field.setAccessible(true);
        return (CuratorFramework) field.get(publisher);
    }

    private static AtomicBoolean getLockHeld(ZkPojoPublisherImpl<?> publisher) throws Exception {
        Field field = ZkPojoPublisherImpl.class.getDeclaredField("lockHeld");
        field.setAccessible(true);
        return (AtomicBoolean) field.get(publisher);
    }

    private void createOrUpdateNode(String node, String dataStr) throws Exception {
        Stat stat = client.checkExists().forPath(node);
        byte[] data = dataStr == null ? new byte[0] : dataStr.getBytes(StandardCharsets.UTF_8);
        if (stat == null) {
            client.create().forPath(node, data);
        } else {
            client.setData().forPath(node, data);
        }
    }

    /**
     * Helper assertion class for asserting multiple aspects of a {@link PublishError}.
     */
    private static class ErrorAssertion {
        private final String message;
        private final String stackTrace;

        private ErrorAssertion(String message) {
            this(message, null);
        }

        private ErrorAssertion(String message, String stackTrace) {
            this.message = message;
            this.stackTrace = stackTrace;
        }

        private void assertMatches(PublishError error) {
            assertThat(error.getMessage()).contains(message);
            if (stackTrace != null) {
                assertThat(error.getStacktrace()).contains(stackTrace);
            } else {
                assertThat(error.getStacktrace()).isNull();
            }
        }
    }

    /**
     * The POJO class used for testing the deserialization of files in the test resources folder.
     */
    public static class TestPojo {
        private String name;
        private int num;

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public int getNum() {
            return num;
        }

        public void setNum(int num) {
            this.num = num;
        }
    }
}
