package datawave.core.common.zookeeper;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.FileOutputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.InstanceSpec;
import org.apache.curator.test.TestingCluster;
import org.apache.curator.test.TestingServer;
import org.apache.zookeeper.server.quorum.QuorumPeer;
import org.awaitility.Awaitility;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.junitpioneer.jupiter.SetSystemProperty;

class ZkUtilsTest {

    /**
     * Tests for {@link ZkUtils#getConnectString(String)}.
     */
    @DisplayName("Method getConnectString()")
    @Nested
    class GetConnectStringTests {

        @TempDir
        Path tempDir;

        @DisplayName("throws an exception when")
        @Nested
        class ExceptionTests {

            @DisplayName("the config string is null")
            @Test
            void testNullConfig() {
                assertThatThrownBy(() -> ZkUtils.getConnectString(null)).isInstanceOf(IllegalArgumentException.class)
                                .hasMessageContaining("config must not be null or blank");
            }

            @DisplayName("the config string is blank")
            @Test
            void testBlankConfig() {
                assertThatThrownBy(() -> ZkUtils.getConnectString("  ")).isInstanceOf(IllegalArgumentException.class)
                                .hasMessageContaining("config must not be null or blank");
            }

            @DisplayName("the config string points to an invalid Zookeeper config file ")
            @Test
            void testInvalidConfigFileContents() throws IOException {
                Properties properties = new Properties();
                properties.put("tickTime", "2000");

                String path = createZookeeperCfgFile(properties);

                assertThatThrownBy(() -> ZkUtils.getConnectString(path)).isInstanceOf(IllegalArgumentException.class)
                                .hasMessageContaining("Unable to parse quorum peer config");
            }
        }

        @DisplayName("returns the original value when given")
        @Nested
        class OriginalValueTest {

            @DisplayName("a plain connect string")
            @Test
            void testPlainConnectStringIsReturnedAsIs() {
                assertEquals("localhost:2181", ZkUtils.getConnectString("localhost:2181"));
            }

            @DisplayName("a non-existent filepath")
            @Test
            void testNonExistentFilePath() {
                String config = tempDir.resolve("non-existent.cfg").toString();
                assertEquals(config, ZkUtils.getConnectString(config));
            }

            @DisplayName("a directory path")
            @Test
            void testDirectoryPath() {
                String config = tempDir.toString();
                assertEquals(config, ZkUtils.getConnectString(config));
            }

            @DisplayName("invalid URI syntax")
            @Test
            void testInvalidURISyntax() {
                String config = "not a valid : uri string";
                assertEquals(config, ZkUtils.getConnectString(config));
            }
        }

        @DisplayName("given a config filepath")
        @Nested
        class ConfigFileTests {

            @DisplayName("will accept the URI scheme file://")
            @Test
            void testFileSchemePointingToConfigFile() throws IOException {
                Properties properties = new Properties();
                properties.put("tickTime", "2000");
                properties.put("dataDir", "/var/zookeeper");
                properties.put("initLimit", "2");
                properties.put("syncLimit", "5");
                properties.put("clientPort", "2181");

                String path = createZookeeperCfgFile(properties);
                assertEquals("0.0.0.0:2181", ZkUtils.getConnectString("file://" + path));
            }

            @DisplayName("without a client port address will return the default address 0.0.0.0")
            @Test
            void testConfigFileWithoutClientPortAddressReturnsDefaultClientPortAddress() throws IOException {
                Properties properties = new Properties();
                properties.put("tickTime", "2000");
                properties.put("dataDir", "/var/zookeeper");
                properties.put("initLimit", "2");
                properties.put("syncLimit", "5");
                properties.put("clientPort", "2181");

                String path = createZookeeperCfgFile(properties);
                assertEquals("0.0.0.0:2181", ZkUtils.getConnectString(path));
            }

            @DisplayName("without servers will return the client port address")
            @Test
            void testConfigFileWithoutServersReturnsDefaultClientPortAddress() throws IOException {
                Properties properties = new Properties();
                properties.put("tickTime", "2000");
                properties.put("dataDir", "/var/zookeeper");
                properties.put("initLimit", "2");
                properties.put("syncLimit", "5");
                properties.put("clientPort", "2181");
                properties.put("clientPortAddress", "192.168.1.50");

                String path = createZookeeperCfgFile(properties);
                InetSocketAddress clientSocketAddress = new InetSocketAddress(InetAddress.getByName("192.168.1.50"), 2181);
                String expected = clientSocketAddress.getHostName() + ":2181";

                assertEquals(expected, ZkUtils.getConnectString(path));
            }

            @DisplayName("with servers will return the server port addresses")
            @SetSystemProperty(key = QuorumPeer.CONFIG_KEY_MULTI_ADDRESS_ENABLED, value = "true")
            @Test
            void testConfigFileWithServersReturnsServerClientPortAddresses() throws IOException {
                // In order to not trigger a QuorumPeer exception, we need to create a myid file with one of the server IDs in it.
                Path myidPath = tempDir.resolve("myid");
                Files.write(myidPath, "1".getBytes(StandardCharsets.UTF_8));

                // Make the dataDir property point to the temp dir so that QuorumPeer can find the myid file.
                Properties properties = new Properties();
                properties.put("tickTime", "2000");
                properties.put("dataDir", "/var/zookeeper");
                properties.put("initLimit", "2");
                properties.put("syncLimit", "5");
                properties.put("clientPort", "2181");
                properties.put("server.1", "zoo1:2888:3888|client1:2888:3888");
                properties.put("server.2", "zoo2:2888:3888|client2:2888:3888");
                properties.setProperty("dataDir", tempDir.toString());

                String path = createZookeeperCfgFile(properties);
                assertEquals("client1:2181,client2:2181", ZkUtils.getConnectString(path));
            }
        }

        private String createZookeeperCfgFile(Properties properties) throws IOException {
            Path configPath = tempDir.resolve("zookeeper.cfg");
            properties.store(new FileOutputStream(configPath.toFile()), null);
            return configPath.toAbsolutePath().toString();
        }
    }

    /**
     * Tests for {@link ZkUtils#isConnected(CuratorFramework)}.
     */
    @DisplayName("Method isConnected()")
    @Nested
    class IsConnectedTests {

        private TestingServer server;
        private CuratorFramework client;

        @BeforeEach
        void setUp() throws Exception {
            server = new TestingServer(true);
            // @formatter:off
            client = CuratorFrameworkFactory.builder()
                    .connectString(server.getConnectString())
                    .sessionTimeoutMs(300000)
                    .connectionTimeoutMs(60000)
                    .retryPolicy(new RetryNTimes(10, 1000))
                    .build();
            // @formatter:on
        }

        @AfterEach
        void tearDown() throws IOException {
            client.close();
            server.close();
        }

        @DisplayName("returns false given null")
        @Test
        void nullClientReturnsFalse() {
            assertFalse(ZkUtils.isConnected(null));
        }

        @DisplayName("returns false given a client that has not been started")
        @Test
        void unstartedClientReturnsFalse() {
            assertFalse(ZkUtils.isConnected(client));
        }

        @DisplayName("returns true given a client that is connected")
        @Test
        void connectedClientReturnsTrue() throws InterruptedException {
            startAndAwaitConnection();
            assertTrue(ZkUtils.isConnected(client));
        }

        @DisplayName("returns false given a client that has lost its connection")
        @Test
        void disconnectedClientReturnsFalse() throws Exception {
            startAndAwaitConnection();

            server.stop();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> !ZkUtils.isConnected(client));
        }

        @DisplayName("returns true given a client that has reconnected")
        @Test
        void reconnectedClientReturnsTrue() throws Exception {
            startAndAwaitConnection();

            server.stop();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> !ZkUtils.isConnected(client));

            server.restart();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> ZkUtils.isConnected(client));
        }

        @DisplayName("returns false given a client that has been closed")
        @Test
        void closedClientReturnsFalse() throws InterruptedException {
            startAndAwaitConnection();

            client.close();
            assertFalse(ZkUtils.isConnected(client));
        }

        @DisplayName("returns true given a client that is connected in read-only mode")
        @SetSystemProperty(key = "readonlymode.enabled", value = "true")
        @Test
        void readOnlyClientReturnsTrue() throws Exception {
            // Use a two-server cluster so that stopping one server leaves the other without a quorum, causing it to serve read-only connections.
            try (TestingCluster cluster = new TestingCluster(2)) {
                cluster.start();
                // @formatter:off
                try (CuratorFramework readOnlyClient = CuratorFrameworkFactory.builder()
                                .connectString(cluster.getConnectString())
                                .canBeReadOnly(true)
                                .sessionTimeoutMs(300000)
                                .connectionTimeoutMs(60000)
                                .retryPolicy(new RetryNTimes(10, 1000))
                                .build()) {
                    // @formatter:on
                    CountDownLatch readOnlyLatch = new CountDownLatch(1);
                    readOnlyClient.getConnectionStateListenable().addListener((c, newState) -> {
                        if (newState == ConnectionState.READ_ONLY) {
                            readOnlyLatch.countDown();
                        }
                    });
                    readOnlyClient.start();
                    assertTrue(readOnlyClient.blockUntilConnected(30, TimeUnit.SECONDS));

                    cluster.killServer(cluster.getInstances().iterator().next());

                    assertTrue(readOnlyLatch.await(60, TimeUnit.SECONDS));
                    assertTrue(ZkUtils.isConnected(readOnlyClient));
                }
            }
        }

        private void startAndAwaitConnection() throws InterruptedException {
            client.start();
            assertTrue(client.blockUntilConnected(30, TimeUnit.SECONDS));
        }
    }

    /**
     * Tests for {@link ZkUtils#checkConnected(CuratorFramework)}.
     */
    @DisplayName("Method checkConnected()")
    @Nested
    class CheckConnectedTests {

        private TestingServer server;
        private CuratorFramework client;

        @BeforeEach
        void setUp() throws Exception {
            server = new TestingServer(true);
            // @formatter:off
            client = CuratorFrameworkFactory.builder()
                    .connectString(server.getConnectString())
                    .sessionTimeoutMs(300000)
                    .connectionTimeoutMs(60000)
                    .retryPolicy(new RetryNTimes(10, 1000))
                    .build();
            // @formatter:on
        }

        @AfterEach
        void tearDown() throws IOException {
            client.close();
            server.close();
        }

        @DisplayName("throws a NullPointerException given null")
        @Test
        void nullClientThrows() {
            assertThatThrownBy(() -> ZkUtils.checkConnected(null)).isInstanceOf(NullPointerException.class).hasMessage("client must not be null");
        }

        @DisplayName("throws an IllegalStateException given a client that has not been started")
        @Test
        void unstartedClientThrows() {
            assertThatThrownBy(() -> ZkUtils.checkConnected(client)).isInstanceOf(IllegalStateException.class)
                            .hasMessage("client must be connected to Zookeeper");
        }

        @DisplayName("does not throw given a client that is connected")
        @Test
        void connectedClientDoesNotThrow() throws InterruptedException {
            client.start();
            assertTrue(client.blockUntilConnected(30, TimeUnit.SECONDS));

            assertThatCode(() -> ZkUtils.checkConnected(client)).doesNotThrowAnyException();
        }

        @DisplayName("throws an IllegalStateException given a client that has lost its connection")
        @Test
        void disconnectedClientThrows() throws Exception {
            client.start();
            assertTrue(client.blockUntilConnected(30, TimeUnit.SECONDS));

            server.stop();
            Awaitility.await().atMost(30, TimeUnit.SECONDS).until(() -> !ZkUtils.isConnected(client));

            assertThatThrownBy(() -> ZkUtils.checkConnected(client)).isInstanceOf(IllegalStateException.class)
                            .hasMessage("client must be connected to Zookeeper");
        }
    }

    /**
     * Tests for {@link ZkUtils#start(CuratorFramework, int, TimeUnit)}.
     */
    @DisplayName("Method start()")
    @Nested
    class StartTests {

        private TestingServer server;
        private CuratorFramework client;

        @BeforeEach
        void setUp() throws Exception {
            server = new TestingServer(true);
            client = createClient(server.getConnectString());
        }

        @AfterEach
        void tearDown() throws IOException {
            client.close();
            server.close();
        }

        @DisplayName("throws an exception when")
        @Nested
        class ExceptionTests {

            @DisplayName("the client is null")
            @Test
            void testNullClient() {
                assertThatThrownBy(() -> ZkUtils.start(null, 30, TimeUnit.SECONDS)).isInstanceOf(NullPointerException.class)
                                .hasMessageContaining("client must not be null");
            }

            @DisplayName("the max wait time is zero")
            @Test
            void testZeroMaxWaitTime() {
                assertThatThrownBy(() -> ZkUtils.start(client, 0, TimeUnit.SECONDS)).isInstanceOf(IllegalArgumentException.class)
                                .hasMessageContaining("maxWaitTime must be greater than 0");
            }

            @DisplayName("the max wait time is negative")
            @Test
            void testNegativeMaxWaitTime() {
                assertThatThrownBy(() -> ZkUtils.start(client, -1, TimeUnit.SECONDS)).isInstanceOf(IllegalArgumentException.class)
                                .hasMessageContaining("maxWaitTime must be greater than 0");
            }

            @DisplayName("the time unit is null")
            @Test
            void testNullTimeUnit() {
                assertThatThrownBy(() -> ZkUtils.start(client, 30, null)).isInstanceOf(NullPointerException.class)
                                .hasMessageContaining("timeUnit must not be null");
            }

            @DisplayName("the client does not connect within the timeout")
            @Timeout(30)
            @Test
            void testConnectionTimeout() {
                // Point the client at a port that no server is listening on.
                try (CuratorFramework unreachableClient = createClient("localhost:" + InstanceSpec.getRandomPort())) {
                    assertThatThrownBy(() -> ZkUtils.start(unreachableClient, 1, TimeUnit.SECONDS)).isInstanceOf(TimeoutException.class)
                                    .hasMessageContaining("Failed to connect to Zookeeper within timeout of 1 SECONDS");
                }
            }

            @DisplayName("the thread is interrupted while waiting for a connection")
            @Timeout(30)
            @Test
            void testInterrupted() {
                try (CuratorFramework unreachableClient = createClient("localhost:" + InstanceSpec.getRandomPort())) {
                    Thread.currentThread().interrupt();
                    try {
                        assertThatThrownBy(() -> ZkUtils.start(unreachableClient, 30, TimeUnit.SECONDS)).isInstanceOf(InterruptedException.class);
                    } finally {
                        // Clear the interrupted flag so that it does not affect other tests.
                        // noinspection ResultOfMethodCallIgnored
                        Thread.interrupted();
                    }
                }
            }
        }

        @DisplayName("does not start the client when the arguments are invalid")
        @Test
        void testClientNotStartedGivenInvalidArguments() {
            assertThatThrownBy(() -> ZkUtils.start(client, 0, TimeUnit.SECONDS)).isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> ZkUtils.start(client, 30, null)).isInstanceOf(NullPointerException.class);
            assertEquals(CuratorFrameworkState.LATENT, client.getState());
        }

        @DisplayName("starts the client and waits for it to connect")
        @Test
        void testClientIsStartedAndConnected() throws Exception {
            ZkUtils.start(client, 30, TimeUnit.SECONDS);
            assertEquals(CuratorFrameworkState.STARTED, client.getState());
            assertTrue(ZkUtils.isConnected(client));
        }

        private CuratorFramework createClient(String connectString) {
            // @formatter:off
            return CuratorFrameworkFactory.builder()
                    .connectString(connectString)
                    .sessionTimeoutMs(300000)
                    .connectionTimeoutMs(60000)
                    .retryPolicy(new RetryNTimes(10, 1000))
                    .build();
            // @formatter:on
        }
    }
}
