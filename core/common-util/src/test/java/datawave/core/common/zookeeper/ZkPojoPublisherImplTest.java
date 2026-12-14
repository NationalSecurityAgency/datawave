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
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.net.InetAddress;
import java.net.URISyntaxException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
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
    private static String validYamlFile;
    private static String nonPojoFile;
    private static String unsupportedFormatFile;

    private ZkPojoPublisherImpl<TestPojo> publisher;
    private final List<TestPojo> pojos = new ArrayList<>();
    private TestingServer server;
    private CuratorFramework client;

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
        ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
        config.setNamespace(NAMESPACE);
        config.setZkClientBuilder(new ZkClientBuilder().setNamespace(NAMESPACE).setConnectString(server.getConnectString()));
        config.setHdfsConfigUrls(null);

        publisher = new ZkPojoPublisherImpl<>(TestPojo.class);
        publisher.setConfiguration(config);
        publisher.setup();
        publisher.createListener(pojos::add);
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
