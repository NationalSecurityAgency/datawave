package datawave.core.common.zookeeper;

import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Status.LISTENER_ERROR;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Status.LOAD_ERROR;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Status.SUCCESS;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Trigger.PATH_NODE_CREATED;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Trigger.PATH_NODE_MODIFIED;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Trigger.TRIGGER_NODE_CREATED;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Trigger.TRIGGER_NODE_DELETED;
import static datawave.core.common.zookeeper.ZkPojoPublisherImpl.Trigger.TRIGGER_NODE_MODIFIED;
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
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MalformedURLException;
import java.net.ServerSocket;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.apache.commons.io.FileUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hdfs.MiniDFSCluster;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.data.Stat;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.fasterxml.jackson.databind.json.JsonMapper;
import com.sun.net.httpserver.HttpServer;

public class ZkPojoPublisherImplTest {

    private static final String NAMESPACE = "pojoPublishers/TestPojo";

    private static final JsonMapper jsonMapper = new JsonMapper();

    private static String validJsonFile;
    private static String validXmlFile;
    private static String validYamlFile;
    private static String nonPojoFile;
    private static String unsupportedFormatFile;

    private ZkPojoPublisherImpl<TestPojo> publisher;
    private final List<TestPojo> pojos = new ArrayList<>();
    private TestingServer server;
    private CuratorFramework client;
    private HttpServer httpServer;

    private static String latestAttemptNode;

    private Instant testStartTime;
    private ZkPojoPublisherImpl.Status expectedStatus;
    private ZkPojoPublisherImpl.Trigger expectedTrigger;
    private final List<ErrorAssertion> errorAssertions = new ArrayList<>();

    @BeforeAll
    static void beforeAll() throws Exception {
        String serverIpAddress = InetAddress.getLocalHost().getHostAddress();
        latestAttemptNode = "/attempts/" + serverIpAddress + "/latest";
        ClassLoader classLoader = ZkPojoPublisherImplTest.class.getClassLoader();

        validJsonFile = getAbsolutePath(classLoader, "zkPojoPublisher/valid.json");
        validXmlFile = getAbsolutePath(classLoader, "zkPojoPublisher/valid.xml");
        validYamlFile = getAbsolutePath(classLoader, "zkPojoPublisher/valid.yaml");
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
        expectedTrigger = null;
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
        if (httpServer != null) {
            httpServer.stop(0);
            httpServer = null;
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

            @DisplayName("the listener cleanup interval is not greater than 0")
            @Test
            void invalidListenerCleanupInterval() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setListenerCleanupInterval(0);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Listener cleanup interval must be greater than 0");
            }

            @DisplayName("the listener cleanup interval unit is null")
            @Test
            void nullListenerCleanupIntervalUnit() {
                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(new ZkClientBuilder().setNamespace("OTHER").setConnectString(server.getConnectString()));
                config.setListenerCleanupIntervalUnit(null);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(NullPointerException.class)
                                .hasMessage("Listener cleanup interval unit cannot be null");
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
            void cacheInitializationTimeout() {
                // Use a client builder that stops the Zookeeper server after the publisher's client connects, preventing the caches from initializing.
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
                        server.stop();
                        return client;
                    }
                };
                // Use a short connection timeout and no retries. Otherwise, starting and closing the caches will block for minutes while Curator retries the
                // lost connection.
                // @formatter:off
                clientBuilder.setNamespace(NAMESPACE)
                                .setConnectString(server.getConnectString())
                                .setConnectionTimeoutMs(1000)
                                .setRetryPolicyBuilder(new RetryNTimesBuilder().setMaxRetries(0).setSleepBetweenRetriesMs(100));
                // @formatter:on

                ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
                config.setNamespace(NAMESPACE);
                config.setZkClientBuilder(clientBuilder);
                config.setZkCacheInitializationTimeout(1L);
                config.setZkCacheInitializationTimeoutUnit(TimeUnit.SECONDS);

                ZkPojoPublisherImpl<TestPojo> publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
                publisher.setConfiguration(config);
                assertThatThrownBy(publisher::setup).hasMessage("Failed to set up publisher").getCause().isInstanceOf(IllegalStateException.class)
                                .hasMessage("Failed to initialize path and trigger caches within 1 SECONDS");

                // Verify that the publisher's Zookeeper client was closed rather than leaked.
                assertThat(publisherClient.get()).isNotNull();
                assertEquals(CuratorFrameworkState.STOPPED, publisherClient.get().getState());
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

    static Stream<Arguments> validFiles() {
        return Stream.of(Arguments.of(validJsonFile, "JSON"), Arguments.of(validXmlFile, "XML"), Arguments.of(validYamlFile, "YAML"));
    }

    @DisplayName("A pojo update")
    @Nested
    class PublishTests {

        @DisplayName("is published when")
        @Nested
        class HappyPaths {

            @DisplayName("loaded from a valid")
            @ParameterizedTest(name = "{1} file")
            @MethodSource("datawave.core.common.zookeeper.ZkPojoPublisherImplTest#validFiles")
            void validFileFormats(String filepath, String format) throws Exception {
                // Set up the /path node beforehand.
                createOrUpdateNode("/path", filepath);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher();

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();

                // Verify that a single pojo was supplied to the listener.
                assertEquals(1, pojos.size());

                // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator that
                // we can
                // verify the attempt nodes.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(SUCCESS);

                assertLatestAttempt();
            }

            @DisplayName("the file has the prefix file://")
            @Test
            void fileHasFilePrefix() throws Exception {
                // Set up the /path node beforehand.
                createOrUpdateNode("/path", "file://" + validJsonFile);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher();

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();

                // Verify that a single pojo was supplied to the listener.
                assertEquals(1, pojos.size());

                // Wait for the attempt time node to be created. This is the last attempt node that is created/updated after a reload and is our indicator that
                // we can
                // verify the attempt nodes.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(SUCCESS);

                assertLatestAttempt();
            }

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

            @DisplayName("the file has the uppercase prefix FILE://")
            @Test
            void fileHasUppercaseFilePrefix() throws Exception {
                // Set up the /path node beforehand.
                createOrUpdateNode("/path", "FILE://" + validJsonFile);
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

            @DisplayName("the file is loaded from a URL with the uppercase prefix HTTP://")
            @Test
            void fileFromUppercaseUrl() throws Exception {
                // Serve the valid JSON file over HTTP, and use an uppercase scheme.
                String url = startHttpServer().replaceFirst("^http://", "HTTP://") + "/valid.json";

                // Set up the /path node beforehand.
                createOrUpdateNode("/path", url);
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

            @DisplayName("the file is loaded from a URL")
            @Test
            void fileFromUrl() throws Exception {
                // Serve the valid JSON file over HTTP.
                String url = startHttpServer() + "/valid.json";

                // Set up the /path node beforehand.
                createOrUpdateNode("/path", url);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher();

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();

                // Verify that a single pojo was supplied to the listener with the contents of the served file.
                assertEquals(1, pojos.size());
                assertEquals("Test", pojos.get(0).getName());
                assertEquals(10, pojos.get(0).getNum());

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

                @DisplayName("has a URL that points to a file that does not exist")
                @Test
                void testNonExistentUrl() throws Exception {
                    // Start an HTTP server that will respond with 404 for the requested file.
                    String url = startHttpServer() + "/i/do/not/exist.json";

                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", url);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Verify a pojo is never supplied to the listener.
                    waitToCheckConfigurationIsNotSupplied();

                    // Wait for the attempt time node to be created.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that a pojo was not supplied to the listener.
                    assertTrue(pojos.isEmpty());

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(LOAD_ERROR);
                    expectError("File not found: " + url, "java.io.FileNotFoundException: " + url);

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

                    // Create the publisher and start listening for trigger events. The default cleanup interval is long enough that the closed listener will
                    // not be removed during the test, ensuring we verify that the closed listener itself ignores the update.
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

                    // Verify that the closed listener is still registered, but was not supplied the pojo.
                    assertThat(publisher.getListeners()).contains(closedListener);
                    assertThat(closedListenerPojos).isEmpty();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }

                @DisplayName("has been removed")
                @Test
                void removedListener() throws Exception {
                    // Set up the /path node beforehand.
                    createOrUpdateNode("/path", validJsonFile);
                    createOrUpdateNode("/trigger", "changeme");

                    // Create the publisher and start listening for trigger events.
                    createPublisher();

                    // Create a listener and remove it from the publisher.
                    List<TestPojo> removedListenerPojos = new CopyOnWriteArrayList<>();
                    CloseableListener removedListener = publisher.createListener(removedListenerPojos::add);
                    publisher.removeListener(removedListener);

                    // Trigger a reload.
                    createOrUpdateNode("/trigger", "");

                    // Wait for the pojo to be supplied to the open listener registered by createPublisher().
                    waitForConfigurationToBeSupplied();
                    assertEquals(1, pojos.size());

                    // Wait for the attempt time node to be created. This is updated after all listeners have been supplied the pojo.
                    waitForLatestAttemptNodeToBeCreated();

                    // Verify that the removed listener was not supplied the pojo.
                    assertThat(removedListenerPojos).isEmpty();

                    // Verify the latest attempt node was updated correctly.
                    expectCause(TRIGGER_NODE_MODIFIED);
                    expectStatus(SUCCESS);

                    assertLatestAttempt();
                }
            }
        }

        @DisplayName("loaded from HDFS")
        @Nested
        @TestInstance(TestInstance.Lifecycle.PER_CLASS)
        class HdfsTests {

            private static final String HDFS_VALID_JSON_FILE = "/zkPojoPublisher/valid.json";

            private java.nio.file.Path tempDir;
            private MiniDFSCluster hdfsCluster;
            private String hdfsUri;
            private String hdfsConfigUrl;

            @BeforeAll
            void startHdfs() throws Exception {
                tempDir = Files.createTempDirectory("ZkPojoPublisherImplTest-hdfs");
                Configuration conf = new Configuration();
                conf.set(MiniDFSCluster.HDFS_MINIDFS_BASEDIR, tempDir.resolve("hdfs").toString());
                hdfsCluster = new MiniDFSCluster.Builder(conf).numDataNodes(1).build();
                hdfsCluster.waitActive();
                hdfsUri = hdfsCluster.getURI().toString();

                // Copy the valid JSON file into HDFS.
                hdfsCluster.getFileSystem().copyFromLocalFile(new org.apache.hadoop.fs.Path(validJsonFile),
                                new org.apache.hadoop.fs.Path(HDFS_VALID_JSON_FILE));

                // Write the cluster's configuration to a file that the publisher can load via hdfsConfigUrls.
                java.nio.file.Path configFile = tempDir.resolve("hdfs-site.xml");
                try (OutputStream out = Files.newOutputStream(configFile)) {
                    hdfsCluster.getConfiguration(0).writeXml(out);
                }
                hdfsConfigUrl = configFile.toUri().toURL().toString();
            }

            @AfterAll
            void stopHdfs() throws IOException {
                if (hdfsCluster != null) {
                    hdfsCluster.shutdown();
                }
                if (tempDir != null) {
                    FileUtils.deleteDirectory(tempDir.toFile());
                }
            }

            @DisplayName("is published when the file exists")
            @Test
            void existingFile() throws Exception {
                // Set up the /path node beforehand.
                createOrUpdateNode("/path", hdfsUri + HDFS_VALID_JSON_FILE);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher(config -> config.setHdfsConfigUrls(hdfsConfigUrl));

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Wait for the pojo to be loaded.
                waitForConfigurationToBeSupplied();

                // Verify that a single pojo was supplied to the listener with the contents of the file.
                assertEquals(1, pojos.size());
                assertEquals("Test", pojos.get(0).getName());
                assertEquals(10, pojos.get(0).getNum());

                // Wait for the attempt time node to be created. This is updated after all listeners have been supplied the pojo.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(SUCCESS);

                assertLatestAttempt();
            }

            @DisplayName("is published when the file has the uppercase prefix HDFS://")
            @Test
            void uppercaseScheme() throws Exception {
                // Set up the /path node beforehand with an uppercase scheme.
                createOrUpdateNode("/path", hdfsUri.replaceFirst("^hdfs://", "HDFS://") + HDFS_VALID_JSON_FILE);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher(config -> config.setHdfsConfigUrls(hdfsConfigUrl));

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

            @DisplayName("is not published when the Hadoop configuration URLs are not configured")
            @Test
            void noHdfsConfigUrls() throws Exception {
                String path = hdfsUri + HDFS_VALID_JSON_FILE;

                // Set up the /path node beforehand.
                createOrUpdateNode("/path", path);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher without any Hadoop configuration URLs.
                createPublisher();

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Verify a pojo is never supplied to the listener.
                waitToCheckConfigurationIsNotSupplied();

                // Wait for the attempt time node to be created.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(LOAD_ERROR);
                expectError("Failed to read contents from file " + path + ": HDFS file paths require hdfsConfigUrls to be configured",
                                "java.io.IOException: HDFS file paths require hdfsConfigUrls to be configured");

                assertLatestAttempt();
            }

            @DisplayName("is not published when the file does not exist")
            @Test
            void nonExistentFile() throws Exception {
                String path = hdfsUri + "/i/do/not/exist.json";

                // Set up the /path node beforehand.
                createOrUpdateNode("/path", path);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher(config -> config.setHdfsConfigUrls(hdfsConfigUrl));

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Verify a pojo is never supplied to the listener.
                waitToCheckConfigurationIsNotSupplied();

                // Wait for the attempt time node to be created.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(LOAD_ERROR);
                expectError("File not found: " + path, "java.io.FileNotFoundException: File does not exist: /i/do/not/exist.json");

                assertLatestAttempt();
            }

            @DisplayName("is not published when the file's host is not the configured file system's host")
            @Test
            void hostFromUriIsUsed() throws Exception {
                // The file exists on the configured file system, but the URI names a different host. The host must not be dropped from the URI.
                String path = "hdfs://no-such-host.invalid:8020" + HDFS_VALID_JSON_FILE;

                // Set up the /path node beforehand.
                createOrUpdateNode("/path", path);
                createOrUpdateNode("/trigger", "changeme");

                // Create the publisher and start listening for trigger events.
                createPublisher(config -> config.setHdfsConfigUrls(hdfsConfigUrl));

                // Trigger a reload.
                createOrUpdateNode("/trigger", "");

                // Verify a pojo is never supplied to the listener.
                waitToCheckConfigurationIsNotSupplied();

                // Wait for the attempt time node to be created.
                waitForLatestAttemptNodeToBeCreated();

                // Verify the latest attempt node was updated correctly.
                expectCause(TRIGGER_NODE_MODIFIED);
                expectStatus(LOAD_ERROR);
                expectError("Failed to read contents from file " + path, "no-such-host.invalid");

                assertLatestAttempt();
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

            // Create /attempts as an ephemeral node. Ephemeral nodes cannot have children, so the publisher will fail to create the latest attempt node.
            client.create().withMode(CreateMode.EPHEMERAL).forPath("/attempts");

            // Create the publisher and start listening for trigger events.
            createPublisher();

            // Trigger a reload.
            createOrUpdateNode("/trigger", "");

            // The failed reload must log its exception rather than throw it from the publish executor's thread. Awaitility fails on uncaught exceptions
            // from any thread by default, so the waits below will also fail if the exception escapes.

            // Verify that the pojo is still supplied to the listener, since listeners are supplied the pojo before the attempt is recorded.
            waitForConfigurationToBeSupplied();
            assertEquals(1, pojos.size());

            // Verify the latest attempt node is never created.
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).until(() -> client.checkExists().forPath(latestAttemptNode) == null);

            // Remove the ephemeral node so that the next attempt can be recorded, and trigger another reload.
            client.delete().forPath("/attempts");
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

    @DisplayName("The listener cleanup executor")
    @Nested
    class ListenerCleanupTests {

        @DisplayName("removes a closed listener after the cleanup interval")
        @Test
        void removesClosedListener() {
            // Create the publisher with a short cleanup interval.
            createPublisher(config -> {
                config.setListenerCleanupInterval(100L);
                config.setListenerCleanupIntervalUnit(TimeUnit.MILLISECONDS);
            });

            // Create a listener and verify it was registered.
            CloseableListener listener = publisher.createListener(pojos::add);
            assertThat(publisher.getListeners()).contains(listener);

            // Close the listener.
            listener.close();

            // Verify the closed listener is eventually removed.
            waitForListenerToBeRemoved(listener);
        }

        @DisplayName("does not remove open listeners")
        @Test
        void doesNotRemoveOpenListeners() {
            // Create the publisher with a short cleanup interval.
            createPublisher(config -> {
                config.setListenerCleanupInterval(100L);
                config.setListenerCleanupIntervalUnit(TimeUnit.MILLISECONDS);
            });

            // Create a mix of open and closed listeners.
            CloseableListener open1 = publisher.createListener(pojos::add);
            CloseableListener closed1 = publisher.createListener(pojos::add);
            CloseableListener open2 = publisher.createListener(pojos::add);
            CloseableListener closed2 = publisher.createListener(pojos::add);
            closed1.close();
            closed2.close();

            // Wait for the closed listeners to be removed.
            waitForListenerToBeRemoved(closed1);
            waitForListenerToBeRemoved(closed2);

            // Verify that the open listeners, including the one registered by createPublisher(), remain.
            assertThat(publisher.getListeners()).hasSize(3).contains(open1, open2).allMatch(listener -> !listener.isClosed());
        }

        @DisplayName("does not remove a closed listener before the cleanup interval has elapsed")
        @Test
        void doesNotRemoveClosedListenerBeforeInterval() {
            // Create the publisher with a cleanup interval that will not elapse during the test.
            createPublisher(config -> {
                config.setListenerCleanupInterval(1L);
                config.setListenerCleanupIntervalUnit(TimeUnit.HOURS);
            });

            // Create and close a listener.
            CloseableListener listener = publisher.createListener(pojos::add);
            listener.close();

            // Verify the closed listener remains registered for the duration of the wait.
            Awaitility.await().during(1, TimeUnit.SECONDS).atMost(2, TimeUnit.SECONDS).until(() -> publisher.getListeners().contains(listener));
        }

        @DisplayName("removes listeners closed after a previous cleanup has run")
        @Test
        void removesListenersAcrossMultipleCleanups() {
            // Create the publisher with a short cleanup interval.
            createPublisher(config -> {
                config.setListenerCleanupInterval(100L);
                config.setListenerCleanupIntervalUnit(TimeUnit.MILLISECONDS);
            });

            CloseableListener first = publisher.createListener(pojos::add);
            CloseableListener second = publisher.createListener(pojos::add);

            // Close the first listener and wait for it to be removed.
            first.close();
            waitForListenerToBeRemoved(first);
            assertThat(publisher.getListeners()).contains(second);

            // Close the second listener and verify a later cleanup run removes it as well.
            second.close();
            waitForListenerToBeRemoved(second);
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

        private final ZkPojoPublisherImpl.PublishAttempt attempt = new ZkPojoPublisherImpl.PublishAttempt(1786412869000L, PATH_NODE_MODIFIED, LOAD_ERROR,
                        List.of(new ZkPojoPublisherImpl.Error("File not found: i/do/not/exist", "java.nio.file.NoSuchFileException: i/do/not/exist")));

        @DisplayName("serializes to the documented JSON format")
        @Test
        void serialize() throws Exception {
            String json = jsonMapper.writeValueAsString(attempt);
            assertEquals(jsonMapper.readTree(ATTEMPT_JSON), jsonMapper.readTree(json));
        }

        @DisplayName("deserializes from the documented JSON format")
        @Test
        void deserialize() throws Exception {
            assertEquals(attempt, jsonMapper.readValue(ATTEMPT_JSON, ZkPojoPublisherImpl.PublishAttempt.class));
        }

        @DisplayName("is unchanged after serializing and deserializing")
        @ParameterizedTest(name = "with status {2}")
        @MethodSource("datawave.core.common.zookeeper.ZkPojoPublisherImplTest#publishAttempts")
        void roundTrip(long timestamp, ZkPojoPublisherImpl.Trigger trigger, ZkPojoPublisherImpl.Status status, List<ZkPojoPublisherImpl.Error> errors)
                        throws Exception {
            ZkPojoPublisherImpl.PublishAttempt original = new ZkPojoPublisherImpl.PublishAttempt(timestamp, trigger, status, errors);
            byte[] json = jsonMapper.writeValueAsBytes(original);
            assertEquals(original, jsonMapper.readValue(json, ZkPojoPublisherImpl.PublishAttempt.class));
        }
    }

    static Stream<Arguments> publishAttempts() {
        // @formatter:off
        return Stream.of(
                        Arguments.of(1786412869000L, TRIGGER_NODE_CREATED, SUCCESS, List.of()),
                        Arguments.of(1786412869001L, PATH_NODE_CREATED, LOAD_ERROR, List.of(ZkPojoPublisherImpl.Error.of("Node does not exist: /path"))),
                        Arguments.of(1786412869002L, TRIGGER_NODE_DELETED, LISTENER_ERROR, List.of(
                                        ZkPojoPublisherImpl.Error.of("Exception thrown by listener A", new NullPointerException("Something bad happened!")),
                                        ZkPojoPublisherImpl.Error.of("Exception thrown by listener B", new IllegalArgumentException("I don't like this pojo.")))));
        // @formatter:on
    }

    @DisplayName("Method removeListener()")
    @Nested
    class RemoveListenerTests {

        @DisplayName("unregisters only the given listener")
        @Test
        void removesOnlyGivenListener() {
            createPublisher();

            CloseableListener toRemove = publisher.createListener(pojos::add);
            CloseableListener toKeep = publisher.createListener(pojos::add);
            assertThat(publisher.getListeners()).hasSize(3).contains(toRemove, toKeep);

            publisher.removeListener(toRemove);

            // Verify that the given listener was removed and the others, including the one registered by createPublisher(), remain.
            assertThat(publisher.getListeners()).hasSize(2).contains(toKeep).doesNotContain(toRemove);
        }

        @DisplayName("does nothing when given a listener that is not registered")
        @Test
        void unregisteredListener() {
            createPublisher();

            CloseableListener listener = publisher.createListener(pojos::add);
            publisher.removeListener(listener);
            assertThat(publisher.getListeners()).hasSize(1);

            // Remove the already-removed listener and a null listener.
            publisher.removeListener(listener);
            publisher.removeListener(null);

            assertThat(publisher.getListeners()).hasSize(1);
        }
    }

    /**
     * Wait with a timeout until the given listener is no longer registered with the publisher.
     */
    private void waitForListenerToBeRemoved(CloseableListener listener) {
        try {
            Awaitility.await().atMost(5, TimeUnit.SECONDS).until(() -> !publisher.getListeners().contains(listener));
        } catch (Exception e) {
            fail("Timeout exceeded while waiting for closed listener to be removed: " + e.getMessage());
        }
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

    private void expectStatus(ZkPojoPublisherImpl.Status status) {
        this.expectedStatus = status;
    }

    private void expectCause(ZkPojoPublisherImpl.Trigger trigger) {
        this.expectedTrigger = trigger;
    }

    private void expectError(String message) {
        this.errorAssertions.add(new ErrorAssertion(message));
    }

    private void expectError(String message, String stacktraceStart) {
        this.errorAssertions.add(new ErrorAssertion(message, stacktraceStart));
    }

    private void assertLatestAttempt() throws Exception {
        ZkPojoPublisherImpl.PublishAttempt actual = getAttempt();
        assertEquals(expectedTrigger, actual.getCause());
        assertEquals(expectedStatus, actual.getStatus());
        assertThat(testStartTime.toEpochMilli()).isLessThanOrEqualTo(actual.getTimestamp());

        List<ZkPojoPublisherImpl.Error> actualErrors = actual.getErrors();
        assertThat(actualErrors).hasSize(errorAssertions.size());
        for (int i = 0; i < errorAssertions.size(); i++) {
            errorAssertions.get(i).assertMatches(actualErrors.get(i));
        }
    }

    private ZkPojoPublisherImpl.PublishAttempt getAttempt() throws Exception {
        Stat stat = client.checkExists().forPath(latestAttemptNode);
        if (stat == null) {
            fail("Expected node " + latestAttemptNode + " to exist");
        }
        byte[] data = client.getData().forPath(latestAttemptNode);
        return jsonMapper.readValue(data, ZkPojoPublisherImpl.PublishAttempt.class);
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
     * Start an HTTP server on an unused port that serves {@code /valid.json} with the contents of {@link #validJsonFile} and responds with 404 for any other
     * path.
     *
     * @return the base URL of the server, e.g. {@code http://localhost:12345}
     */
    private String startHttpServer() throws IOException {
        byte[] validJson = Files.readAllBytes(Paths.get(validJsonFile));
        httpServer = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        httpServer.createContext("/", exchange -> {
            try {
                if (exchange.getRequestURI().getPath().equals("/valid.json")) {
                    exchange.sendResponseHeaders(200, validJson.length);
                    exchange.getResponseBody().write(validJson);
                } else {
                    exchange.sendResponseHeaders(404, -1);
                }
            } finally {
                exchange.close();
            }
        });
        httpServer.start();
        return "http://localhost:" + httpServer.getAddress().getPort();
    }

    /**
     * Return a port that nothing is currently listening on.
     */
    private static int getUnusedPort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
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
     * Helper assertion class for asserting multiple aspects of a {@link ZkPojoPublisherImpl.Error}.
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

        private void assertMatches(ZkPojoPublisherImpl.Error error) {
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
