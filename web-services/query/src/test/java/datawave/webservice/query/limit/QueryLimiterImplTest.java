package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertTimeout;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

import java.io.IOException;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import org.springframework.context.ApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.configuration.RefreshLifecycle;
import datawave.core.common.zookeeper.CloseableListener;
import datawave.core.common.zookeeper.ZkClientBuilder;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;
import datawave.core.common.zookeeper.ZkPojoPublisherImpl;
import datawave.core.common.zookeeper.ZkUtils;

/**
 * Tests for {@link QueryLimiterImpl} that tests checking query limits and tracking/untracking queries with a working Zookeeper instance.
 */
class QueryLimiterImplTest {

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
     * Tests for {@link QueryLimiterImpl#setup()}.
     */
    @DisplayName("Method setup()")
    @Nested
    class SetupTests {

        @DisplayName("throws an exception when")
        @Nested
        class ExpectedExceptions {
            @DisplayName("the limiter configuration is null")
            @Test
            void nullLimiterConfiguration() {
                QueryLimiterImpl limiter = new QueryLimiterImpl();

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("Limiter configuration cannot be null");
                // @formatter:on
            }

            @DisplayName("the query limit configuration is null")
            @Test
            void nullQueryLimitConfiguration() {
                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                config.setMode(QueryLimiterMode.ENFORCE);
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize limit provider")
                                .getCause()
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("Query limit configuration cannot be null");
                // @formatter:on
            }

            @DisplayName("the default user limit is less than 1")
            @Test
            void defaultUserLimitLessThanOne() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(0);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize limit provider")
                                .getCause()
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Default user query limit must be greater than 0");
                // @formatter:on
            }

            @DisplayName("the default system limit is 0")
            @Test
            void defaultSystemLimitIsZero() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setDefaultSystemQueryLimit(0);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize limit provider")
                                .getCause()
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Default system query limit must not be 0");
                // @formatter:on
            }

            @DisplayName("the internal max cache size is less than 1")
            @Test
            void internalMaxCacheSizeLessThanOne() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setInternalCacheMaxSize(0);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize limit provider")
                                .getCause()
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Internal max cache size must be greater than 0");
                // @formatter:on
            }

            @DisplayName("the zookeeper client builder is null")
            @Test
            void nullZkClientBuilder() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setInternalCacheMaxSize(200);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize Zookeeper client")
                                .getCause()
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("Zookeeper client builder cannot be null");
                // @formatter:on
            }

            @DisplayName("the zookeeper client connect timeout is less than 1")
            @Test
            void zkClientConnectTimeoutLessThanOne() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setInternalCacheMaxSize(200);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);
                config.setZkClientBuilder(new ZkClientBuilder());
                config.setZkClientConnectTimeout(0);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize Zookeeper client")
                                .getCause()
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("Zookeeper client connect timeout must be greater than 0");
                // @formatter:on
            }

            @DisplayName("the zookeeper client connect timeout unit is null")
            @Test
            void nullZkClientConnectTimeoutUnit() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setInternalCacheMaxSize(200);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);
                config.setZkClientBuilder(new ZkClientBuilder());
                config.setZkClientConnectTimeoutUnit(null);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize Zookeeper client")
                                .getCause()
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("Zookeeper client connect timeout unit cannot be null");
                // @formatter:on
            }

            @DisplayName("the heartbeat cleanup interval is less than 1")
            @Test
            void heartbeatCleanupIntervalLessThanOne() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setInternalCacheMaxSize(200);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);
                config.setZkClientBuilder(new ZkClientBuilder().setConnectString(server.getConnectString()));
                config.setHeartbeatCleanupInterval(0);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize heartbeat cache")
                                .getCause()
                                .isInstanceOf(IllegalArgumentException.class)
                                .hasMessage("cleanup interval must be greater than 0");
                // @formatter:on
            }

            @DisplayName("the heartbeat cleanup interval unit is null")
            @Test
            void nullHeartbeatCleanupUnit() {
                QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
                limitConfig.setDefaultUserQueryLimit(100);
                limitConfig.setInternalCacheMaxSize(200);

                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(limitConfig);
                config.setZkClientBuilder(new ZkClientBuilder().setConnectString(server.getConnectString()));
                config.setHeartbeatCleanupIntervalUnit(null);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize heartbeat cache")
                                .getCause()
                                .isInstanceOf(NullPointerException.class)
                                .hasMessage("cleanup interval unit must not be null");
                // @formatter:on
            }
        }

        @DisplayName("after activation fails")
        @Nested
        class FailedActivationTests {

            @DisplayName("Cleans up Zookeeper-dependent resources after heartbeat cache intialization fails for mode")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
            void closesClientAfterHeartbeatCacheInitializationFails(QueryLimiterMode mode) {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                QueryLimiterImplConfiguration config = spy(createConfig(mode));
                config.setHeartbeatCleanupInterval(0);
                AtomicReference<CuratorFramework> allocatedClient = new AtomicReference<>();
                doAnswer(invocation -> {
                    allocatedClient.set(getZookeeperClient(limiter));
                    return invocation.callRealMethod();
                }).when(config).getHeartbeatCleanupInterval();
                ReflectionTestUtils.setField(limiter, "config", config);

                try {
                    assertThatThrownBy(limiter::setup).hasRootCauseInstanceOf(IllegalArgumentException.class)
                                    .hasRootCauseMessage("cleanup interval must be greater than 0");

                    assertThat(allocatedClient.get()).isNotNull();
                    assertThat(allocatedClient.get().getState()).isEqualTo(CuratorFrameworkState.STOPPED);
                    assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                    assertThat(getZookeeperClient(limiter)).isNull();
                    assertThat(getHeartbeatCache(limiter)).isNull();
                    assertThat(getActiveQueryTracker(limiter)).isNull();
                } finally {
                    limiter.close();
                }
            }

            @DisplayName("Cleans up Zookeeper-dependent resources after tracker initialization fails for mode")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
            void closesResourcesAfterTrackerInitializationFails(QueryLimiterMode mode) throws Exception {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                QueryLimiterImplConfiguration config = spy(createConfig(mode));
                config.setNodeCreationTimeout(0);
                AtomicReference<CuratorFramework> allocatedClient = new AtomicReference<>();
                AtomicReference<QueryHeartbeatCache> allocatedCache = new AtomicReference<>();
                // Capture the real resources before tracker construction validates the timeout.
                doAnswer(invocation -> {
                    allocatedClient.set(getZookeeperClient(limiter));
                    allocatedCache.set(getHeartbeatCache(limiter));
                    return invocation.callRealMethod();
                }).when(config).getNodeCreationTimeout();
                ReflectionTestUtils.setField(limiter, "config", config);

                try {
                    // Each failed initialization attempt must release its own resources.
                    for (int attempt = 0; attempt < 2; attempt++) {
                        assertThatThrownBy(limiter::setup).hasRootCauseInstanceOf(IllegalArgumentException.class)
                                        .hasRootCauseMessage("nodeCreationTimeout must be greater than 0");

                        ScheduledExecutorService executor = getField(allocatedCache.get(), ScheduledExecutorService.class, "cleanupExecutor");
                        assertThat(executor.isShutdown()).isTrue();
                        assertThat(executor.isTerminated()).isTrue();
                        assertThat(allocatedClient.get().getState()).isEqualTo(CuratorFrameworkState.STOPPED);
                        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                        assertThat(getZookeeperClient(limiter)).isNull();
                        assertThat(getHeartbeatCache(limiter)).isNull();
                        assertThat(getActiveQueryTracker(limiter)).isNull();
                    }

                    // A corrected configuration must allocate fresh resources and resume tracking.
                    limiter.setConfiguration(createConfig(mode));
                    limiter.setup();
                    assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                    assertThat(getZookeeperClient(limiter)).isNotSameAs(allocatedClient.get());
                    assertThat(getHeartbeatCache(limiter)).isNotSameAs(allocatedCache.get());
                    limiter.markActive("retried-query", "user", "system", "logic");
                    assertThat(limiter.getActiveQueries()).contains("retried-query");
                    limiter.markInactive("retried-query");
                } finally {
                    limiter.close();
                }
            }

            @DisplayName("Fails fast without connecting a Zookeeper client when the limits are invalid")
            @Test
            void failsFastWithoutZkClientWhenLimitsAreInvalid() throws Exception {
                SignallingZkClientBuilder builder = new SignallingZkClientBuilder(server.getConnectString());
                QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);
                config.setZkClientBuilder(builder);
                config.setZkClientConnectTimeout(30);
                config.setZkClientConnectTimeoutUnit(TimeUnit.SECONDS);
                config.getLimitConfiguration().setDefaultUserQueryLimit(0);
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // Make Zookeeper unreachable, so that connecting a client would wait for the connect timeout.
                server.stop();

                try {
                    assertTimeout(Duration.ofSeconds(5),
                                    () -> assertThatThrownBy(limiter::setup).hasRootCauseMessage("Default user query limit must be greater than 0"));

                    assertThat(builder.lastClient()).isNull();
                    assertThat(getZookeeperClient(limiter)).isNull();
                    assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                } finally {
                    limiter.close();
                }
            }

            @DisplayName("Retains tracked queries after setup fails for bad config for mode")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
            void preservesTrackedQueriesAfterFailedReconfiguration(QueryLimiterMode mode) throws Exception {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                QueryLimiterImplConfiguration config = createConfig(mode);
                config.getLimitConfiguration().setDefaultUserQueryLimit(1);
                limiter.setConfiguration(config);
                limiter.setup();

                try {
                    limiter.markActive("existing-query", "user", "system", "logic");
                    CuratorFramework client = getZookeeperClient(limiter);
                    QueryHeartbeatCache cache = getHeartbeatCache(limiter);
                    ScheduledExecutorService executor = getField(cache, ScheduledExecutorService.class, "cleanupExecutor");
                    QueryHeartbeat heartbeat = cache.get("existing-query");

                    QueryLimiterImplConfiguration badConfig = createConfig(QueryLimiterMode.ENFORCE);
                    badConfig.setLimitConfiguration(null);
                    limiter.setConfiguration(badConfig);
                    assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);

                    assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                    assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);
                    assertThat(executor.isShutdown()).isFalse();
                    assertThat(cache.get("existing-query")).isSameAs(heartbeat);

                    limiter.setConfiguration(config);
                    limiter.setup();
                    assertThat(getZookeeperClient(limiter)).isSameAs(client);
                    assertThat(getHeartbeatCache(limiter)).isSameAs(cache);
                    assertThat(cache.get("existing-query")).isSameAs(heartbeat);
                    assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isEqualTo(mode == QueryLimiterMode.ENFORCE);
                } finally {
                    limiter.close();
                }
            }
        }

        @DisplayName("transitions state from")
        @Nested
        class StateTransitions {

            @DisplayName("UNINITIALIZED to FAILED after failure")
            @Test
            void failureWithUninitializedState() {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.UNINITIALIZED);

                QueryLimiterImplConfiguration badConfig = new QueryLimiterImplConfiguration();
                badConfig.setMode(QueryLimiterMode.ENFORCE);
                limiter.setConfiguration(badConfig);
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            @DisplayName("UNINITIALIZED to READY after success")
            @Test
            void successWithUninitializedState() {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.UNINITIALIZED);

                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            }

            @DisplayName("READY to FAILED after failure")
            @Test
            void failureWithReadyState() {
                // Create a query limiter in state READY.
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);

                // Call setup with a bad configuration.
                QueryLimiterImplConfiguration badConfig = new QueryLimiterImplConfiguration();
                badConfig.setMode(QueryLimiterMode.ENFORCE);
                limiter.setConfiguration(badConfig);
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);

                // Verify that the limiter is in state FAILED.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            @DisplayName("READY to READY after success")
            @Test
            void successWithReadyState() {
                // Create a query limiter in state READY.
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);

                // Set a different valid configuration, and call setup.
                QueryLimiterImplConfiguration newConfig = createConfig(QueryLimiterMode.ENFORCE);
                newConfig.getLimitConfiguration().setDefaultUserQueryLimit(500);
                limiter.setConfiguration(newConfig);
                limiter.setup();

                // Verify that the limiter is in state READY, and is enabled.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            }

            @DisplayName("CLOSED to FAILED after failure")
            @Test
            void failureWithClosedState() {
                // Create and shutdown a limiter to put it in the CLOSED state.
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.close();

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);

                // Call setup with a bad configuration.
                QueryLimiterImplConfiguration badConfig = new QueryLimiterImplConfiguration();
                badConfig.setMode(QueryLimiterMode.ENFORCE);
                limiter.setConfiguration(badConfig);
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);

                // Verify that the limiter is in state FAILED.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            @DisplayName("CLOSED to READY after success")
            @Test
            void successWithClosedState() {
                // Create a limiter with a good configuration, put it in an active state, and then close it.
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();
                limiter.close();

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);

                // Call setup with a good configuration.
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();

                // Verify that the limiter is in state READY, and is enabled.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            }
        }

        @DisplayName("correctly")
        @Nested
        class BasicFunctionality {

            @DisplayName("does not initialize resources when the mode is DISABLED")
            @Test
            void disabledMode() {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.DISABLED));

                // The limit provider, zookeeper client, heartbeat cache, and active query tracker should be null before setup is called.
                assertThat(getLimitProvider(limiter)).isNull();
                assertThat(getZookeeperClient(limiter)).isNull();
                assertThat(getHeartbeatCache(limiter)).isNull();
                assertThat(getActiveQueryTracker(limiter)).isNull();

                // Call setup() to initialize the limiter.
                limiter.setup();

                // The limit provider, zookeeper client, heartbeat cache, and active query tracker should be null after setup is called.
                assertThat(getLimitProvider(limiter)).isNull();
                assertThat(getZookeeperClient(limiter)).isNull();
                assertThat(getHeartbeatCache(limiter)).isNull();
                assertThat(getActiveQueryTracker(limiter)).isNull();
            }

            @DisplayName("recreates the limit providers after a second successful call")
            @Test
            void limitProvidersAreRecreatedAfterSuccess() {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));

                // The limit provider should be null before setup() is called.
                assertThat(getLimitProvider(limiter)).isNull();

                // Call setup to initialize the providers.
                limiter.setup();

                LimitProvider limitProvider1 = getLimitProvider(limiter);

                // The limit provider should not null after setup() is called.
                assertThat(limitProvider1).isNotNull();

                // Call setup again to reinitialize the providers.
                limiter.setup();

                // Get the new limit provider.
                LimitProvider limitProvider2 = getLimitProvider(limiter);

                // Verify they are not the same limit providers.
                assertThat(limitProvider2).isNotSameAs(limitProvider1);
            }

            @DisplayName("nullifies the limit providers after a second failing call")
            @Test
            void limitProvidersAreNullAfterFailure() {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));

                // The limit provider should be null before setup() is called.
                assertThat(getLimitProvider(limiter)).isNull();

                // Call setup to initialize the providers.
                limiter.setup();

                // The limit provider should not be null after the first successful call to setup().
                assertThat(getLimitProvider(limiter)).isNotNull();

                // Set the limiter with a bad configuration.
                QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(null);
                limiter.setConfiguration(config);

                // Call setup() again to reinitialize the providers.
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);

                // The limit provider should be null after setup() was called with a bad configuration.
                assertThat(getLimitProvider(limiter)).isNull();
            }

            @DisplayName("nullifies the zookeeper client after the client connection times out")
            @Test
            void zookeeperClientIsNullAfterConnectionTimeout() throws IOException {
                // Create the query limiter with a valid configuration with a small timeout for the zookeeper client connection.
                QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);
                config.setZkClientConnectTimeout(10);
                config.setZkClientConnectTimeoutUnit(TimeUnit.MILLISECONDS);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // Stop the Zookeeper server so a connection can't be established.
                server.stop();

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to activate limiter")
                                .getCause()
                                .isInstanceOf(RuntimeException.class)
                                .hasMessage("Failed to initialize Zookeeper client")
                                .getCause()
                                .isInstanceOf(TimeoutException.class)
                                .hasMessage("Failed to connect to Zookeeper within timeout of 10 MILLISECONDS");
                // @formatter:on

                // Verify that the Zookeeper client was cleaned up and null
                assertThat(getZookeeperClient(limiter)).isNull();
            }

            @DisplayName("does not affect the zookeeper client after a second successful call")
            @Test
            void zookeeperClientIsSameAfterSuccess() {
                assertFieldIsSameAfterSecondSuccessfulSetup(QueryLimiterImplTest.this::getZookeeperClient);
            }

            @DisplayName("does not affect the heartbeat cache after a second successful call")
            @Test
            void heartbeatCacheIsSameAfterSuccess() {
                assertFieldIsSameAfterSecondSuccessfulSetup(QueryLimiterImplTest.this::getHeartbeatCache);
            }

            @DisplayName("does not affect the active query tracker after a second successful call")
            @Test
            void activeQueryTrackerIsSameAfterSuccess() {
                assertFieldIsSameAfterSecondSuccessfulSetup(QueryLimiterImplTest.this::getActiveQueryTracker);
            }

            @DisplayName("makes the active query tracker consult the current query logic cache rather than the one present when it was created")
            @Test
            void activeQueryTrackerUsesCurrentQueryLogicCache() throws Exception {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();
                QueryLogicCache originalCache = getField(limiter, QueryLogicCache.class, "queryLogicCache");
                ActiveQueryTracker tracker = getActiveQueryTracker(limiter);
                try {
                    // Replace the query logic cache with one that reports a query logic as already tracked.
                    QueryLogicCache replacementCache = mock(QueryLogicCache.class);
                    when(replacementCache.contains("ReplacedCacheLogic")).thenReturn(true);
                    ReflectionTestUtils.setField(limiter, "queryLogicCache", replacementCache);
                    originalCache.close();

                    limiter.markActive("query-1", "user", "system", "ReplacedCacheLogic");
                    limiter.markActive("query-2", "user", "system", "OtherLogic");

                    // The same tracker skipped creating the node for the query logic the replacement cache contains, and created the other.
                    assertThat(getActiveQueryTracker(limiter)).isSameAs(tracker);
                    CuratorFramework client = getZookeeperClient(limiter);
                    assertThat(client.checkExists().forPath("/queryLogics/ReplacedCacheLogic")).isNull();
                    assertThat(client.checkExists().forPath("/queryLogics/OtherLogic")).isNotNull();
                } finally {
                    limiter.close();
                }
            }

            @DisplayName("stops counting a query marked inactive by another caller as soon as its heartbeat is stored")
            @Test
            void markInactiveRightAfterHeartbeatIsStored() throws Exception {
                QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);
                config.getLimitConfiguration().setDefaultUserQueryLimit(1);
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);
                limiter.setup();
                try {
                    // As soon as the heartbeat is stored, mark the query inactive, as the active query synchronizer may do for a query not yet in the query
                    // cache, and let the query's create and delete events be handled before markActive() continues.
                    QueryCountsCache countsCache = getField(limiter, QueryCountsCache.class, "queryCountsCache");
                    Map<?,?> countedQueries = (Map<?,?>) ReflectionTestUtils.getField(countsCache, "countedQueries");
                    Set<?> unconfirmedDeletes = (Set<?>) ReflectionTestUtils.getField(countsCache, "unconfirmedDeletes");
                    String path = ActiveQueryTracker.getQueryIdPath("query-1");
                    QueryHeartbeatCache heartbeatCache = spy(getHeartbeatCache(limiter));
                    doAnswer(invocation -> {
                        invocation.callRealMethod();
                        await().atMost(Duration.ofSeconds(5)).until(() -> countedQueries.containsKey(path));
                        limiter.markInactive("query-1");
                        await().atMost(Duration.ofSeconds(5)).until(() -> !countedQueries.containsKey(path) && unconfirmedDeletes.isEmpty());
                        return null;
                    }).when(heartbeatCache).put(any());
                    ReflectionTestUtils.setField(limiter, "heartbeatCache", heartbeatCache);

                    limiter.markActive("query-1", "user", "system", "logic");

                    // The query is not counted, and nothing is left waiting for Zookeeper events that will never arrive.
                    await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
                        assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
                        assertThat((Map<?,?>) ReflectionTestUtils.getField(countsCache, "unconfirmedCreates")).isEmpty();
                        assertThat((Set<?>) ReflectionTestUtils.getField(countsCache, "unconfirmedDeletes")).isEmpty();
                    });
                    assertThat(limiter.getActiveQueries()).isEmpty();
                } finally {
                    limiter.close();
                }
            }

            private <T> void assertFieldIsSameAfterSecondSuccessfulSetup(Function<QueryLimiterImpl,T> fieldFunction) {
                assertFieldIsSameBetweenCallsToSetup(fieldFunction, queryLimiter -> {
                    QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);
                    config.getLimitConfiguration().setDefaultUserQueryLimit(500);
                    queryLimiter.setConfiguration(config);
                    queryLimiter.setup();
                });
            }

            private <T> void assertFieldIsSameBetweenCallsToSetup(Function<QueryLimiterImpl,T> fieldFunction, Consumer<QueryLimiterImpl> secondSetup) {
                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));

                // The field should be null before setup() is called.
                assertThat(fieldFunction.apply(limiter)).isNull();

                // The field should not be null after setup() is called for the first time.
                limiter.setup();
                T fieldAfterFirstSetup = fieldFunction.apply(limiter);
                assertThat(fieldAfterFirstSetup).isNotNull();

                // Call setup() again.
                secondSetup.accept(limiter);

                // The field should still be the same instance after setup() is called the second time.
                T fieldAfterSecondSetup = fieldFunction.apply(limiter);
                assertThat(fieldAfterSecondSetup).isSameAs(fieldAfterFirstSetup);
            }

        }
    }

    /**
     * Tests for {@link QueryLimiterImpl#close()}
     */
    @DisplayName("Method close()")
    @Nested
    class CloseTests {

        @DisplayName("nullifies all internal resources when the query limiter mode is")
        @ParameterizedTest(name = "{0}")
        @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
        void nullifiesInitializedProperties(QueryLimiterMode mode) {
            // Create a working limiter.
            QueryLimiterImpl limiter = new QueryLimiterImpl();
            QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);

            // Use a mode that will result in the internal resources being initialized.
            config.setMode(mode);
            limiter.setConfiguration(config);
            limiter.setup();

            // All internal resources should be initialized.
            assertThat(getLimitProvider(limiter)).isNotNull();
            assertThat(getZookeeperClient(limiter)).isNotNull();
            assertThat(getHeartbeatCache(limiter)).isNotNull();
            assertThat(getActiveQueryTracker(limiter)).isNotNull();

            // Shutdown the limiter.
            limiter.close();

            // All internal resources should be null.
            assertThat(getLimitProvider(limiter)).isNull();
            assertThat(getZookeeperClient(limiter)).isNull();
            assertThat(getHeartbeatCache(limiter)).isNull();
            assertThat(getActiveQueryTracker(limiter)).isNull();
        }

        @DisplayName("will not throw an error when the mode is DISABLED")
        @Test
        void nullifiesNonInitializedProperties() {
            // Create a working limiter.
            QueryLimiterImpl limiter = new QueryLimiterImpl();
            limiter.setConfiguration(createConfig(QueryLimiterMode.DISABLED));
            limiter.setup();

            // All internal resources should not be initialized.
            assertThat(getLimitProvider(limiter)).isNull();
            assertThat(getZookeeperClient(limiter)).isNull();
            assertThat(getHeartbeatCache(limiter)).isNull();
            assertThat(getActiveQueryTracker(limiter)).isNull();

            // Shutdown the limiter. This should not result in an exception
            assertDoesNotThrow(() -> limiter.close());

            // All internal resources should be null.
            assertThat(getLimitProvider(limiter)).isNull();
            assertThat(getZookeeperClient(limiter)).isNull();
            assertThat(getHeartbeatCache(limiter)).isNull();
            assertThat(getActiveQueryTracker(limiter)).isNull();
        }

        @DisplayName("transitions to a CLOSED state")
        @Test
        void resultsInClosedState() {
            // Create a working limiter.
            QueryLimiterImpl limiter = new QueryLimiterImpl();
            limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
            limiter.setup();

            limiter.close();

            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);
        }

        @DisplayName("call be called multiple times without error")
        @Test
        void callBeCalledMultipleTimes() {
            // Create a working limiter.
            QueryLimiterImpl limiter = new QueryLimiterImpl();
            limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
            limiter.setup();

            limiter.close();
            limiter.close();
        }
    }

    /**
     * Tests for how {@link QueryLimiterImpl#onRefresh(RefreshLifecycle)} handles failures.
     */
    @DisplayName("Method onRefresh()")
    @Nested
    class OnRefreshTests {

        private QueryLimiterImpl limiter;
        private ApplicationContext context;
        private ZkPojoPublisherImpl<QueryLimitConfiguration> publisher;
        private CloseableListener listener;

        @BeforeEach
        void setUp() {
            publisher = mockPublisher();
            listener = mock(CloseableListener.class);
            when(publisher.createListener(any())).thenReturn(listener);
            context = mock(ApplicationContext.class);

            limiter = new QueryLimiterImpl();
            limiter.setConfiguration(createConfigWithPublisher(QueryLimiterMode.ENFORCE));
            usePublisher(limiter, publisher);
            ReflectionTestUtils.setField(limiter, "applicationContext", context);
            limiter.setup();
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
        }

        @AfterEach
        void tearDown() {
            limiter.close();
        }

        @DisplayName("leaves the limiter unchanged when fetching the refreshed configuration fails")
        @Test
        void getBeanFails() throws Exception {
            QueryLimiterImplConfiguration originalConfig = getField(limiter, QueryLimiterImplConfiguration.class, "config");
            CuratorFramework client = getZookeeperClient(limiter);
            LimitProvider limitProvider = getLimitProvider(limiter);
            RuntimeException beanException = new RuntimeException("bean queryLimiterConfig unavailable");
            when(context.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class)).thenThrow(beanException);

            assertThatThrownBy(() -> limiter.onRefresh(RefreshLifecycle.COMPLETE)).isSameAs(beanException);

            // The limiter keeps its state, configuration, and resources, and continues to enforce limits.
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            assertThat(getField(limiter, QueryLimiterImplConfiguration.class, "config")).isSameAs(originalConfig);
            assertThat(getLimitConfigPublisher(limiter)).isSameAs(publisher);
            assertThat(getLimitConfigUpdateListener(limiter)).isSameAs(listener);
            verify(listener, never()).close();
            assertThat(getZookeeperClient(limiter)).isSameAs(client);
            assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);
            assertThat(getLimitProvider(limiter)).isSameAs(limitProvider);
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
        }

        @DisplayName("fails the limiter and retains tracked queries when activation fails, and recovers on a later refresh")
        @Test
        void activationFailsWithTrackedQueries() throws Exception {
            limiter.markActive("query", "user", "system", "logic");
            CuratorFramework client = getZookeeperClient(limiter);

            // Refresh with invalid limits and an unchanged publisher configuration.
            QueryLimiterImplConfiguration invalidConfig = createConfigWithPublisher(QueryLimiterMode.ENFORCE);
            invalidConfig.getLimitConfiguration().setDefaultUserQueryLimit(0);
            givenRefreshedBeans(invalidConfig, mockPublisher());

            assertThatThrownBy(() -> limiter.onRefresh(RefreshLifecycle.COMPLETE)).hasMessage("Failed to activate limiter")
                            .hasRootCauseMessage("Default user query limit must be greater than 0");

            // The limiter is FAILED, the original publisher was kept, and the tracked query and its Zookeeper client were retained.
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            assertThat(getLimitConfigPublisher(limiter)).isSameAs(publisher);
            assertThat(getLimitProvider(limiter)).isNull();
            assertThat(getZookeeperClient(limiter)).isSameAs(client);
            assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);
            assertThat(getHeartbeatCache(limiter).get("query")).isNotNull();

            // A later successful refresh recovers the limiter, reusing the retained client and counting the tracked query.
            QueryLimiterImplConfiguration refreshedConfig = createConfigWithPublisher(QueryLimiterMode.ENFORCE, "refreshed");
            refreshedConfig.getLimitConfiguration().setDefaultUserQueryLimit(1);
            CloseableListener refreshedListener = mock(CloseableListener.class);
            ZkPojoPublisherImpl<QueryLimitConfiguration> refreshedPublisher = mockPublisher();
            when(refreshedPublisher.createListener(any())).thenReturn(refreshedListener);
            givenRefreshedBeans(refreshedConfig, refreshedPublisher);

            limiter.onRefresh(RefreshLifecycle.COMPLETE);

            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            assertThat(getZookeeperClient(limiter)).isSameAs(client);
            assertThat(getLimitConfigPublisher(limiter)).isSameAs(refreshedPublisher);
            assertThat(getLimitConfigUpdateListener(limiter)).isSameAs(refreshedListener);
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();
        }

        @DisplayName("continues activation without a publisher when the publisher cannot be set up while queries are tracked")
        @Test
        void publisherSetupFailsWithTrackedQueries() throws Exception {
            limiter.markActive("query", "user", "system", "logic");
            CuratorFramework client = getZookeeperClient(limiter);

            // Refresh with a changed publisher configuration, for which the new publisher cannot be set up.
            QueryLimiterImplConfiguration refreshedConfig = createConfigWithPublisher(QueryLimiterMode.ENFORCE, "failing");
            refreshedConfig.getLimitConfiguration().setDefaultUserQueryLimit(1);
            ZkPojoPublisherImpl<QueryLimitConfiguration> failingPublisher = mockPublisher();
            doThrow(new RuntimeException("cannot set up publisher")).when(failingPublisher).setup();
            givenRefreshedBeans(refreshedConfig, failingPublisher);

            limiter.onRefresh(RefreshLifecycle.COMPLETE);

            // The limiter is READY without a publisher, the original listener was closed and its publisher shut down, and the tracked query and its
            // Zookeeper client were retained and counted.
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            verify(listener).close();
            verify(publisher).shutdown();
            assertThat(getLimitConfigPublisher(limiter)).isNull();
            assertThat(getLimitConfigUpdateListener(limiter)).isNull();
            assertThat(getLimitProvider(limiter)).isNotNull();
            assertThat(getZookeeperClient(limiter)).isSameAs(client);
            assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);
            assertThat(getHeartbeatCache(limiter).get("query")).isNotNull();
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();
        }

        @DisplayName("fails the limiter and closes Zookeeper resources when activation fails without tracked queries")
        @Test
        void activationFailsWithoutTrackedQueries() {
            CuratorFramework client = getZookeeperClient(limiter);
            ZkPojoPublisherImpl<QueryLimitConfiguration> failingPublisher = mockPublisher();
            doThrow(new RuntimeException("cannot set up publisher")).when(failingPublisher).setup();
            givenRefreshedBeans(createConfigWithPublisher(QueryLimiterMode.ENFORCE, "failing"), failingPublisher);

            assertThatThrownBy(() -> limiter.onRefresh(RefreshLifecycle.COMPLETE)).hasMessage("Failed to activate limiter");

            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            assertThat(getZookeeperClient(limiter)).isNull();
            assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STOPPED);
            assertThat(getHeartbeatCache(limiter)).isNull();
            assertThat(getActiveQueryTracker(limiter)).isNull();
        }

        @DisplayName("enforces query logic group limits after a refresh that reuses the query logic cache")
        @Test
        void queryLogicGroupLimitsEnforcedAfterRefresh() throws Exception {
            QueryLogicCache queryLogicCache = getField(limiter, QueryLogicCache.class, "queryLogicCache");

            // Refresh twice with a query logic group limit of 1, so that the query logic cache is reused by each new limit provider.
            for (int i = 0; i < 2; i++) {
                QueryLimiterImplConfiguration refreshedConfig = createConfigWithPublisher(QueryLimiterMode.ENFORCE);
                QueryLogicGroupLimitConfiguration groupConfig = new QueryLogicGroupLimitConfiguration();
                groupConfig.setGroupName("TLD");
                groupConfig.setQueryLogicPattern("TLDQueryLogic");
                groupConfig.setQueryLimit(1);
                refreshedConfig.getLimitConfiguration().setQueryLogicGroupConfigs(List.of(groupConfig));
                givenRefreshedBeans(refreshedConfig, mockPublisher());

                limiter.onRefresh(RefreshLifecycle.COMPLETE);
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            }

            // The query logic cache was reused, and only the current limit provider listens to it.
            assertThat(getField(limiter, QueryLogicCache.class, "queryLogicCache")).isSameAs(queryLogicCache);
            assertThat(getField(queryLogicCache, List.class, "listeners")).hasSize(1);

            // Start a query that meets the group limit.
            limiter.markActive("query", "user", "system", "TLDQueryLogic");

            QueryLimiterResponse response = limiter.checkLimits("user", "system", "TLDQueryLogic");
            assertThat(response.metLimit()).isTrue();
            assertThat(response.getMessage()).isEqualTo("User 'user' has reached limit of 1 running queries for query logic group 'TLD'");
        }

        /**
         * Supply the given configuration on refresh, and the given publisher if the limiter creates a new one.
         */
        private void givenRefreshedBeans(QueryLimiterImplConfiguration config, ZkPojoPublisherImpl<QueryLimitConfiguration> publisher) {
            when(context.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class)).thenReturn(config);
            usePublisher(limiter, publisher);
        }
    }

    /**
     * Tests for publishing new {@link QueryLimitConfiguration} instances to a {@link QueryLimiterImpl} via its limit configuration publisher.
     */
    @DisplayName("Query limit configuration updates")
    @Nested
    class LimitConfigurationUpdateTests {

        private QueryLimiterImpl limiter;
        private ZkPojoPublisherImpl<QueryLimitConfiguration> publisher;
        private CloseableListener listener;

        @BeforeEach
        void setUp() {
            publisher = mockPublisher();
            listener = mock(CloseableListener.class);
            when(publisher.createListener(any())).thenReturn(listener);

            limiter = new QueryLimiterImpl();
            usePublisher(limiter, publisher);
        }

        @AfterEach
        void tearDown() {
            limiter.close();
        }

        @DisplayName("listener")
        @Nested
        class ListenerRegistration {

            @DisplayName("is registered with the publisher on setup when the mode is")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
            void registeredOnSetup(QueryLimiterMode mode) {
                limiter.setConfiguration(createConfigWithPublisher(mode));
                limiter.setup();

                verify(publisher, times(1)).createListener(any());
                assertThat(getLimitConfigUpdateListener(limiter)).isSameAs(listener);
            }

            @DisplayName("is not registered when the mode is DISABLED")
            @Test
            void notRegisteredWhenDisabled() {
                limiter.setConfiguration(createConfigWithPublisher(QueryLimiterMode.DISABLED));
                limiter.setup();

                verify(publisher, never()).createListener(any());
                assertThat(getLimitConfigUpdateListener(limiter)).isNull();
            }

            @DisplayName("is not registered, and the publisher is not created, when no publisher configuration is supplied")
            @Test
            void notRegisteredWithoutPublisherConfiguration() {
                limiter.setConfiguration(createConfig(QueryLimiterMode.ENFORCE));
                limiter.setup();

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                verify(publisher, never()).setup();
                assertThat(getLimitConfigPublisher(limiter)).isNull();
                assertThat(getLimitConfigUpdateListener(limiter)).isNull();
            }

            @DisplayName("is not registered, and the limiter fails, when the publisher cannot be set up")
            @Test
            void notRegisteredWhenPublisherSetupFails() {
                RuntimeException setupException = new RuntimeException("cannot set up publisher");
                doThrow(setupException).when(publisher).setup();
                limiter.setConfiguration(createConfigWithPublisher(QueryLimiterMode.ENFORCE));

                // @formatter:off
                assertThatThrownBy(limiter::setup)
                                .hasMessage("Failed to activate limiter")
                                .hasRootCause(setupException);
                // @formatter:on
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                verify(publisher, never()).createListener(any());
                assertThat(getLimitConfigPublisher(limiter)).isNull();
                assertThat(getLimitConfigUpdateListener(limiter)).isNull();
            }

            @DisplayName("is closed, and the publisher shut down, on close()")
            @Test
            void closedAndRemovedOnClose() {
                limiter.setConfiguration(createConfigWithPublisher(QueryLimiterMode.ENFORCE));
                limiter.setup();

                limiter.close();

                verify(listener).close();
                verify(publisher).shutdown();
                assertThat(getLimitConfigPublisher(limiter)).isNull();
                assertThat(getLimitConfigUpdateListener(limiter)).isNull();
            }

            @DisplayName("is registered again when setup() is called after close()")
            @Test
            void registeredAgainAfterClose() {
                limiter.setConfiguration(createConfigWithPublisher(QueryLimiterMode.ENFORCE));
                limiter.setup();
                limiter.close();

                limiter.setup();

                verify(publisher, times(2)).createListener(any());
                assertThat(getLimitConfigUpdateListener(limiter)).isSameAs(listener);
            }
        }

        @DisplayName("are applied")
        @Nested
        class AppliedUpdates {

            @DisplayName("by rebuilding the limit provider from the new configuration")
            @Test
            void rebuildsLimitProvider() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                LimitProvider originalProvider = getLimitProvider(limiter);
                QueryLimitConfiguration newLimitConfig = createLimitConfig(50);

                publish(newLimitConfig);

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isNotNull().isNotSameAs(originalProvider);
                // The applied configuration is a copy of the published configuration.
                assertThat(getAppliedLimitConfig()).isEqualTo(newLimitConfig.deepCopy()).isNotSameAs(newLimitConfig);
            }

            @DisplayName("and enforced by subsequent limit checks")
            @Test
            void newLimitsAreEnforced() throws Exception {
                QueryLimiterImplConfiguration config = createConfigWithPublisher(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(createLimitConfig(100));
                limiter.setConfiguration(config);
                limiter.setup();
                limiter.markActive("query-1", "user", "system", "logic");
                limiter.markActive("query-2", "user", "system", "logic");

                // Two queries do not meet the original default user limit of 100.
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();

                publish(createLimitConfig(2));

                // Two queries meet the new default user limit of 2.
                QueryLimiterResponse response = limiter.checkLimits("user", "system", "logic");
                assertThat(response.metLimit()).isTrue();
                assertThat(response.getMessage()).isEqualTo("User 'user' has reached limit of 2 running queries");
            }

            @DisplayName("without affecting Zookeeper resources or tracked queries for mode")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
            void preservesZookeeperResourcesAndTrackedQueries(QueryLimiterMode mode) throws Exception {
                givenReadyLimiter(mode);
                limiter.markActive("existing-query", "user", "system", "logic");
                CuratorFramework client = getZookeeperClient(limiter);
                QueryHeartbeatCache cache = getHeartbeatCache(limiter);
                ActiveQueryTracker tracker = getActiveQueryTracker(limiter);
                QueryHeartbeat heartbeat = cache.get("existing-query");

                publish(createLimitConfig(50));

                assertThat(getZookeeperClient(limiter)).isSameAs(client);
                assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);
                assertThat(getHeartbeatCache(limiter)).isSameAs(cache);
                assertThat(getActiveQueryTracker(limiter)).isSameAs(tracker);
                assertThat(cache.get("existing-query")).isSameAs(heartbeat);
                assertThat(limiter.getActiveQueries()).containsExactly("existing-query");
            }

            @DisplayName("in order when multiple updates are published")
            @Test
            void latestUpdateWins() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                QueryLimitConfiguration latestLimitConfig = createLimitConfig(25);

                publish(createLimitConfig(50));
                publish(latestLimitConfig);

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getAppliedLimitConfig()).isEqualTo(latestLimitConfig.deepCopy());
            }

            @DisplayName("to a FAILED limiter whose limits were invalid, recovering it")
            @Test
            void recoversFailedLimiterWithInvalidLimits() throws Exception {
                // Set up the limiter with invalid limits. The listener is registered before the limits are validated.
                givenFailedLimiter(createLimitConfig(0));
                assertThat(getLimitConfigUpdateListener(limiter)).isSameAs(listener);
                assertThat(getZookeeperClient(limiter)).isNull();

                publish(createLimitConfig(2));

                // The limiter is ready, and its Zookeeper-dependent resources have been initialized.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isNotNull();
                assertThat(getZookeeperClient(limiter)).isNotNull();
                assertThat(getHeartbeatCache(limiter)).isNotNull();
                assertThat(getActiveQueryTracker(limiter)).isNotNull();

                // The new limits are enforced.
                limiter.markActive("query-1", "user", "system", "logic");
                limiter.markActive("query-2", "user", "system", "logic");
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();
            }

            @DisplayName("to a FAILED limiter with identical limits, re-attempting activation")
            @Test
            void reactivatesFailedLimiterWithIdenticalLimits() throws Exception {
                // Fail setup with valid limits by making Zookeeper unreachable.
                QueryLimiterImplConfiguration config = createConfigWithPublisher(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(createLimitConfig(100));
                config.setZkClientConnectTimeout(500);
                config.setZkClientConnectTimeoutUnit(TimeUnit.MILLISECONDS);
                limiter.setConfiguration(config);
                server.stop();
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class).hasRootCauseInstanceOf(TimeoutException.class);
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);

                // Make Zookeeper reachable again, and allow enough time for the client to connect.
                server.restart();
                QueryLimiterImplConfiguration appliedConfig = getField(limiter, QueryLimiterImplConfiguration.class, "config");
                appliedConfig.setZkClientConnectTimeout(30);
                appliedConfig.setZkClientConnectTimeoutUnit(TimeUnit.SECONDS);

                // Publish limits identical to the current limits.
                QueryLimitConfiguration identicalLimitConfig = getAppliedLimitConfig().deepCopy();
                publish(identicalLimitConfig);

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isNotNull();
                assertThat(getZookeeperClient(limiter)).isNotNull();
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            }

            @DisplayName("as a copy that is not affected by later changes to the published configuration")
            @Test
            void appliesCopy() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                QueryLimitConfiguration newLimitConfig = createLimitConfig(2);
                publish(newLimitConfig);
                LimitProvider providerAfterUpdate = getLimitProvider(limiter);

                // Modify the published instance, as another listener supplied the same instance could.
                newLimitConfig.setDefaultUserQueryLimit(1);
                newLimitConfig.setDefaultSystemQueryLimit(0);

                assertThat(getAppliedLimitConfig().getDefaultUserQueryLimit()).isEqualTo(2);
                assertThat(getAppliedLimitConfig().getDefaultSystemQueryLimit()).isEqualTo(100);
                assertThat(getLimitProvider(limiter)).isSameAs(providerAfterUpdate);

                // The limits applied from the original published configuration are still enforced.
                limiter.markActive("query-1", "user", "system", "logic");
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
                limiter.markActive("query-2", "user", "system", "logic");
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();
            }
        }

        @DisplayName("are ignored when")
        @Nested
        class IgnoredUpdates {

            @DisplayName("the new configuration is identical to the current configuration other than unset lists")
            @Test
            void identicalConfigurationWithUnsetLists() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                LimitProvider originalProvider = getLimitProvider(limiter);
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();

                // The applied configuration was copied by setConfiguration(), which replaces unset lists with empty lists. A published configuration with the
                // same limits, but unset lists, is not equal to it.
                QueryLimitConfiguration unsetListsLimitConfig = new QueryLimitConfiguration();
                unsetListsLimitConfig.setDefaultUserQueryLimit(originalLimitConfig.getDefaultUserQueryLimit());
                unsetListsLimitConfig.setDefaultSystemQueryLimit(originalLimitConfig.getDefaultSystemQueryLimit());
                unsetListsLimitConfig.setInternalCacheMaxSize(originalLimitConfig.getInternalCacheMaxSize());
                assertThat(unsetListsLimitConfig.getUserConfigs()).isNull();
                assertThat(originalLimitConfig.getUserConfigs()).isEmpty();
                assertThat(unsetListsLimitConfig).isNotEqualTo(originalLimitConfig);

                publish(unsetListsLimitConfig);

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isSameAs(originalProvider);
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
            }

            @DisplayName("the new configuration is identical to the current configuration")
            @Test
            void identicalConfiguration() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                LimitProvider originalProvider = getLimitProvider(limiter);
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();

                // An equal, but not the same, instance of the current configuration.
                QueryLimitConfiguration identicalLimitConfig = originalLimitConfig.deepCopy();
                assertThat(identicalLimitConfig).isEqualTo(originalLimitConfig).isNotSameAs(originalLimitConfig);

                publish(identicalLimitConfig);

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isSameAs(originalProvider);
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
            }
        }

        @DisplayName("are rejected with an exception when")
        @Nested
        class RejectedUpdates {

            @DisplayName("the new configuration is null")
            @Test
            void nullConfiguration() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                LimitProvider originalProvider = getLimitProvider(limiter);
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();

                // @formatter:off
                assertThatThrownBy(() -> publish(null))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("New query limit configuration is null, cannot apply query limit update");
                // @formatter:on

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isSameAs(originalProvider);
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
            }

            @DisplayName("the limiter configuration has since been set to null")
            @Test
            void nullLimiterConfiguration() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);

                // Calling setup() directly with a null configuration fails, and leaves the existing listener registered.
                limiter.setConfiguration(null);
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                assertThat(getLimitConfigUpdateListener(limiter)).isSameAs(listener);

                // @formatter:off
                assertThatThrownBy(() -> publish(createLimitConfig(50)))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Limiter configuration is null, cannot apply query limit update");
                // @formatter:on

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            @DisplayName("the limiter mode has since been changed to DISABLED")
            @Test
            void disabledMode() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);

                Consumer<QueryLimitConfiguration> consumer = captureConsumer();

                // Calling setup() directly with a DISABLED configuration closes the listener and shuts down the publisher.
                limiter.setConfiguration(createConfigWithPublisher(QueryLimiterMode.DISABLED));
                limiter.setup();
                verify(listener).close();
                verify(publisher).shutdown();
                assertThat(getLimitConfigUpdateListener(limiter)).isNull();
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();

                // Invoke the captured consumer directly, as if the publisher delivered an update before evicting the closed listener.
                // @formatter:off
                assertThatThrownBy(() -> consumer.accept(createLimitConfig(50)))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Query limiter mode is DISABLED, cannot apply query limit update");
                // @formatter:on

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isNull();
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
            }

            @DisplayName("the limiter is closed")
            @Test
            void closedLimiter() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                Consumer<QueryLimitConfiguration> consumer = captureConsumer();
                limiter.close();

                // Invoke the captured consumer directly, as if the publisher delivered an update before evicting the closed listener.
                // @formatter:off
                assertThatThrownBy(() -> consumer.accept(createLimitConfig(50)))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Query limiter has state CLOSED, cannot apply query limit update to limiter that is not in state READY or FAILED");
                // @formatter:on

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);
                assertThat(getLimitProvider(limiter)).isNull();
                assertThat(getZookeeperClient(limiter)).isNull();
            }

            @DisplayName("the new configuration is invalid")
            @Test
            void invalidConfiguration() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                LimitProvider originalProvider = getLimitProvider(limiter);
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();

                // A default user limit of 0 is rejected by the LimitProvider.
                // @formatter:off
                assertThatThrownBy(() -> publish(createLimitConfig(0)))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Cannot apply update for an invalid query limit configuration")
                                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                                .hasRootCauseMessage("Default user query limit must be greater than 0");
                // @formatter:on

                // The limiter remains usable with the original limits.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isSameAs(originalProvider);
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            }

            @DisplayName("the new configuration has a default system limit of 0")
            @Test
            void zeroDefaultSystemLimit() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                LimitProvider originalProvider = getLimitProvider(limiter);
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();
                QueryLimitConfiguration newLimitConfig = createLimitConfig(50);
                newLimitConfig.setDefaultSystemQueryLimit(0);

                // @formatter:off
                assertThatThrownBy(() -> publish(newLimitConfig))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Cannot apply update for an invalid query limit configuration")
                                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                                .hasRootCauseMessage("Default system query limit must not be 0");
                // @formatter:on

                // The limiter remains usable with the original limits, and does not reject every query.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getLimitProvider(limiter)).isSameAs(originalProvider);
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            }

            @DisplayName("the new configuration has a system limit of 0")
            @Test
            void zeroSystemLimit() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();
                QueryLimitConfiguration newLimitConfig = createLimitConfig(50);
                SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
                systemConfig.setSystemPattern("system");
                systemConfig.setQueryLimit(0);
                newLimitConfig.setSystemConfigs(List.of(systemConfig));

                // @formatter:off
                assertThatThrownBy(() -> publish(newLimitConfig))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Cannot apply update for an invalid query limit configuration")
                                .hasRootCauseInstanceOf(IllegalArgumentException.class)
                                .hasRootCauseMessage("Query limit of 0 given for system pattern 'system', query limit must not be 0");
                // @formatter:on

                // The limiter remains usable with the original limits, and does not reject every query on the system.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            }

            @DisplayName("the new configuration is invalid and the limiter is FAILED")
            @Test
            void invalidConfigurationForFailedLimiter() {
                givenFailedLimiter(createLimitConfig(0));

                // @formatter:off
                assertThatThrownBy(() -> publish(createLimitConfig(0)))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Cannot apply update for an invalid query limit configuration")
                                .hasRootCauseMessage("Default user query limit must be greater than 0");
                // @formatter:on

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                assertThat(getLimitProvider(limiter)).isNull();
            }

            @DisplayName("the limiter fails to re-activate after applying the new configuration")
            @Test
            void reactivationFails() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);

                // Replace the applied configuration with a spy whose mode becomes null, which fails re-activation after the update passes validation.
                QueryLimiterImplConfiguration config = spy(getField(limiter, QueryLimiterImplConfiguration.class, "config"));
                ReflectionTestUtils.setField(limiter, "config", config);
                doReturn(null).when(config).getMode();

                // @formatter:off
                assertThatThrownBy(() -> publish(createLimitConfig(50)))
                                .isInstanceOf(ConfigurationUpdateException.class)
                                .hasMessage("Failed to re-activate query limiter after query limit config update")
                                .hasRootCauseInstanceOf(NullPointerException.class)
                                .hasRootCauseMessage("Limiter mode cannot be null");
                // @formatter:on

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                assertThat(getLimitProvider(limiter)).isNull();
            }
        }

        @DisplayName("published while a request holds the read lock")
        @Nested
        class ConcurrentRequests {

            private final CountDownLatch requestEntered = new CountDownLatch(1);
            private final CountDownLatch releaseRequest = new CountDownLatch(1);

            @AfterEach
            void releaseBlockedRequests() {
                releaseRequest.countDown();
            }

            @DisplayName("waits for an in-progress checkLimits() call, which uses the original limits")
            @Test
            void waitsForCheckLimits() throws Exception {
                givenReadyLimiterWithUserLimit(1);
                limiter.markActive("query", "user", "system", "logic");
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();
                blockRequestsInCountsCache();

                // Start a limit check that holds the read lock until released.
                CompletableFuture<QueryLimiterResponse> check = CompletableFuture.supplyAsync(() -> {
                    try {
                        return limiter.checkLimits("user", "system", "logic");
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    }
                });
                assertThat(requestEntered.await(10, TimeUnit.SECONDS)).isTrue();

                QueryLimitConfiguration newLimitConfig = createLimitConfig(50);
                CompletableFuture<Void> update = CompletableFuture.runAsync(() -> publish(newLimitConfig));

                // The update waits for the limit check to finish.
                assertUpdateWaitsForRequest(update);

                releaseRequest.countDown();
                // The limit check finished using the original user limit of 1, which the tracked query meets.
                assertThat(check.get(10, TimeUnit.SECONDS).metLimit()).isTrue();
                update.get(10, TimeUnit.SECONDS);

                // The update was then applied, and the new user limit of 50 is not met.
                assertThat(getAppliedLimitConfig()).isEqualTo(newLimitConfig.deepCopy());
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            }

            @DisplayName("waits for an in-progress markActive() call, whose query remains tracked")
            @Test
            void waitsForMarkActive() throws Exception {
                givenReadyLimiterWithUserLimit(1);
                blockRequestsInTracker();

                // Start marking a query active, holding the read lock until released.
                CompletableFuture<Void> mark = CompletableFuture.runAsync(() -> {
                    try {
                        limiter.markActive("query", "user", "system", "logic");
                    } catch (Exception e) {
                        throw new CompletionException(e);
                    }
                });
                assertThat(requestEntered.await(10, TimeUnit.SECONDS)).isTrue();

                QueryLimitConfiguration newLimitConfig = createLimitConfig(1);
                newLimitConfig.setDefaultSystemQueryLimit(1);
                CompletableFuture<Void> update = CompletableFuture.runAsync(() -> publish(newLimitConfig));

                // The update waits for the query to be marked active.
                assertUpdateWaitsForRequest(update);

                releaseRequest.countDown();
                mark.get(10, TimeUnit.SECONDS);
                update.get(10, TimeUnit.SECONDS);

                // The query remains tracked after the update, and counts against the new system limit.
                assertThat(getAppliedLimitConfig()).isEqualTo(newLimitConfig.deepCopy());
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                assertThat(limiter.getActiveQueries()).containsExactly("query");
                assertThat(limiter.checkLimits("otherUser", "system", "logic").metLimit()).isTrue();
            }

            private void givenReadyLimiterWithUserLimit(int defaultUserQueryLimit) {
                QueryLimiterImplConfiguration config = createConfigWithPublisher(QueryLimiterMode.ENFORCE);
                config.setLimitConfiguration(createLimitConfig(defaultUserQueryLimit));
                limiter.setConfiguration(config);
                limiter.setup();
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            }

            /**
             * Replace the limiter's active query tracker with a spy that blocks every call until {@link #releaseRequest} is counted down. Requests that use the
             * tracker do so while holding the limiter's read lock.
             */
            private void blockRequestsInTracker() {
                ActiveQueryTracker tracker = getActiveQueryTracker(limiter);
                ActiveQueryTracker blockingTracker = mock(ActiveQueryTracker.class, withSettings().spiedInstance(tracker).defaultAnswer(invocation -> {
                    requestEntered.countDown();
                    assertThat(releaseRequest.await(30, TimeUnit.SECONDS)).isTrue();
                    return invocation.callRealMethod();
                }));
                ReflectionTestUtils.setField(limiter, "activeQueryTracker", blockingTracker);
            }

            /**
             * Replace the limiter's query counts cache with a spy that blocks calls to {@link QueryCountsCache#getTotalUserQueries(String)} until
             * {@link #releaseRequest} is counted down. {@link QueryLimiterImpl#checkLimits(String, String, String)} makes this call while holding the limiter's
             * read lock.
             */
            private void blockRequestsInCountsCache() {
                QueryCountsCache blockingCache = spy(getField(limiter, QueryCountsCache.class, "queryCountsCache"));
                doAnswer(invocation -> {
                    requestEntered.countDown();
                    assertThat(releaseRequest.await(30, TimeUnit.SECONDS)).isTrue();
                    return invocation.callRealMethod();
                }).when(blockingCache).getTotalUserQueries(anyString());
                ReflectionTestUtils.setField(limiter, "queryCountsCache", blockingCache);
            }

            private void assertUpdateWaitsForRequest(CompletableFuture<Void> update) {
                QueryLimitConfiguration originalLimitConfig = getAppliedLimitConfig();
                await().during(Duration.ofMillis(500)).atMost(Duration.ofSeconds(2)).until(() -> !update.isDone());
                assertThat(getAppliedLimitConfig()).isSameAs(originalLimitConfig);
            }
        }

        private void givenFailedLimiter(QueryLimitConfiguration invalidLimitConfig) {
            QueryLimiterImplConfiguration config = createConfigWithPublisher(QueryLimiterMode.ENFORCE);
            config.setLimitConfiguration(invalidLimitConfig);
            limiter.setConfiguration(config);
            assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
        }

        private void givenReadyLimiter(QueryLimiterMode mode) {
            limiter.setConfiguration(createConfigWithPublisher(mode));
            limiter.setup();
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
        }

        /**
         * Capture the consumer the limiter registered with the mock publisher.
         */
        private Consumer<QueryLimitConfiguration> captureConsumer() {
            @SuppressWarnings("unchecked")
            ArgumentCaptor<Consumer<QueryLimitConfiguration>> captor = ArgumentCaptor.forClass(Consumer.class);
            verify(publisher).createListener(captor.capture());
            return captor.getValue();
        }

        /**
         * Publish the given configuration to the limiter in the same way the publisher would supply it to a registered listener.
         */
        private void publish(QueryLimitConfiguration limitConfig) {
            captureConsumer().accept(limitConfig);
        }

        private QueryLimitConfiguration getAppliedLimitConfig() {
            return getField(limiter, QueryLimiterImplConfiguration.class, "config").getLimitConfiguration();
        }

        private QueryLimitConfiguration createLimitConfig(int defaultUserQueryLimit) {
            QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
            limitConfig.setDefaultUserQueryLimit(defaultUserQueryLimit);
            limitConfig.setDefaultSystemQueryLimit(100);
            limitConfig.setInternalCacheMaxSize(200);
            return limitConfig;
        }
    }

    /**
     * Tests for how a {@link QueryLimiterImpl} behaves as its connection to Zookeeper changes.
     */
    @DisplayName("Zookeeper connection state")
    @Nested
    class ZookeeperConnectionStateTests {

        /**
         * The maximum time an operation may take when it should fail open. This is far below the time Curator would block on a foreground operation while
         * disconnected.
         */
        private final Duration failOpenTimeout = Duration.ofSeconds(5);

        private QueryLimiterImpl limiter;

        @AfterEach
        void tearDown() {
            if (limiter != null) {
                limiter.close();
            }
        }

        @DisplayName("is tracked")
        @Nested
        class Tracking {

            @DisplayName("as connected after setup")
            @Test
            void connectedAfterSetup() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);

                assertThat(isZkConnected(limiter)).isTrue();
            }

            @DisplayName("as disconnected after the Zookeeper server stops")
            @Test
            void disconnectedAfterServerStops() throws IOException {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);

                givenServerStopped();

                assertThat(isZkConnected(limiter)).isFalse();
                // A lost connection does not change the state of the limiter.
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
            }

            @DisplayName("as connected again after the Zookeeper server restarts")
            @Test
            void connectedAfterServerRestarts() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                givenServerStopped();

                givenServerRestarted();

                assertThat(isZkConnected(limiter)).isTrue();
            }

            @DisplayName("as disconnected after close()")
            @Test
            void disconnectedAfterClose() {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);

                limiter.close();

                assertThat(isZkConnected(limiter)).isFalse();
            }

            @DisplayName("as disconnected when the mode is DISABLED")
            @Test
            void disconnectedWhenDisabled() {
                givenReadyLimiter(QueryLimiterMode.DISABLED);

                assertThat(isZkConnected(limiter)).isFalse();
            }
        }

        @DisplayName("fails open when disconnected for")
        @Nested
        class FailsOpenWhenDisconnected {

            @DisplayName("checkLimits() by reporting that no limit is met when limits are enforced")
            @Test
            void checkLimitsWhenEnforced() throws Exception {
                givenReadyLimiterWithUserLimit(QueryLimiterMode.ENFORCE, 1);
                limiter.markActive("query-1", "user", "system", "logic");
                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();

                givenServerStopped();

                assertTimeout(failOpenTimeout, () -> {
                    QueryLimiterResponse response = limiter.checkLimits("user", "system", "logic");
                    assertThat(response.metLimit()).isFalse();
                    assertThat(response.getMessage()).isNull();
                });
            }

            @DisplayName("markActive() by not tracking the query with mode")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
            void markActiveWhenTracked(QueryLimiterMode mode) throws IOException {
                givenReadyLimiter(mode);
                givenServerStopped();

                assertTimeout(failOpenTimeout, () -> assertDoesNotThrow(() -> limiter.markActive("new-query", "user", "system", "logic")));
                assertThat(limiter.getActiveQueries()).doesNotContain("new-query");
            }
        }

        @DisplayName("does not affect operations that do not require Zookeeper when disconnected for")
        @Nested
        class UnaffectedWhenDisconnected {

            @DisplayName("checkLimits() when the mode is TRACK_ONLY")
            @Test
            void checkLimitsWhenTrackOnly() throws Exception {
                givenReadyLimiter(QueryLimiterMode.TRACK_ONLY);
                givenServerStopped();

                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            }

            @DisplayName("getActiveQueries() and markInactive()")
            @Test
            void localQueryTracking() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                limiter.markActive("query-1", "user", "system", "logic");
                limiter.markActive("query-2", "user", "system", "logic");
                givenServerStopped();

                assertTimeout(failOpenTimeout, () -> assertThat(limiter.getActiveQueries()).containsExactlyInAnyOrder("query-1", "query-2"));

                assertTimeout(failOpenTimeout, () -> limiter.markInactive("query-1"));
                assertThat(limiter.getActiveQueries()).containsExactly("query-2");

                assertTimeout(failOpenTimeout, () -> limiter.markInactive(List.of("query-2")));
                assertThat(limiter.getActiveQueries()).isEmpty();
            }

            @DisplayName("close() with tracked queries")
            @Test
            void close() throws Exception {
                givenReadyLimiter(QueryLimiterMode.ENFORCE);
                limiter.markActive("query-1", "user", "system", "logic");
                limiter.markActive("query-2", "user", "system", "logic");
                givenServerStopped();

                assertTimeout(failOpenTimeout, () -> limiter.close());

                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);
                assertThat(getZookeeperClient(limiter)).isNull();
                assertThat(getHeartbeatCache(limiter)).isNull();
            }

            @DisplayName("all methods when the mode is DISABLED")
            @Test
            void disabledMode() throws Exception {
                givenReadyLimiter(QueryLimiterMode.DISABLED);
                givenServerStopped();

                assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
                assertDoesNotThrow(() -> limiter.markActive("query-1", "user", "system", "logic"));
                assertThat(limiter.getActiveQueries()).isEmpty();
                assertDoesNotThrow(() -> limiter.markInactive("query-1"));
            }
        }

        @DisplayName("does not block other threads while connecting to Zookeeper during")
        @Nested
        class DoesNotBlockWhileConnecting {

            /**
             * The connect timeout for clients that cannot reach Zookeeper.
             */
            private static final int CONNECT_TIMEOUT_SECONDS = 3;

            /**
             * The timeout for a Zookeeper cache that never becomes healthy. The other thread's calls are checked for a shorter period than this.
             */
            private static final int CACHE_TIMEOUT_SECONDS = 5;

            /**
             * The maximum time a call from another thread may take while a client is connecting. This is well below {@link #CONNECT_TIMEOUT_SECONDS}.
             */
            private final Duration unblockedTimeout = Duration.ofSeconds(1);

            @DisplayName("setup()")
            @Test
            void setup() throws Exception {
                SignallingZkClientBuilder builder = new SignallingZkClientBuilder(server.getConnectString());
                limiter = new QueryLimiterImpl();
                limiter.setConfiguration(createConfigWithBuilder(QueryLimiterMode.ENFORCE, builder));
                server.stop();

                CompletableFuture<Void> setup = CompletableFuture.runAsync(limiter::setup);
                builder.awaitConnecting();

                // Another thread is not blocked while setup() waits for the client to connect.
                assertTimeout(unblockedTimeout, () -> assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.UNINITIALIZED));
                assertThat(setup).isNotDone();

                // Setup fails once the connect timeout elapses.
                assertThatThrownBy(setup::join).hasRootCauseInstanceOf(TimeoutException.class);
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            @DisplayName("setup() while waiting for the query logic cache to become healthy")
            @Test
            void setupWaitingForCaches() {
                QueryLimiterImplConfiguration config = createConfig(QueryLimiterMode.ENFORCE);
                config.setQueryLogicCacheTimeout(CACHE_TIMEOUT_SECONDS);
                config.setQueryLogicCacheTimeoutUnit(TimeUnit.SECONDS);
                limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);

                // Query logic caches created on this thread never become healthy, so setup() waits for the full cache timeout. Construction mocking only
                // applies to the thread that enables it, so setup() runs on this thread, and another thread checks that it is not blocked.
                CountDownLatch cacheCreated = new CountDownLatch(1);
                CompletableFuture<Void> otherThread = CompletableFuture.runAsync(() -> {
                    try {
                        assertThat(cacheCreated.await(30, TimeUnit.SECONDS)).isTrue();
                        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
                        while (System.nanoTime() < deadline) {
                            assertTimeout(unblockedTimeout, () -> assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.UNINITIALIZED));
                            Thread.sleep(100);
                        }
                    } catch (InterruptedException e) {
                        throw new RuntimeException(e);
                    }
                });
                try (MockedConstruction<QueryLogicCache> ignored = mockConstruction(QueryLogicCache.class, (cache, context) -> cacheCreated.countDown())) {
                    // Setup fails once the cache timeout elapses.
                    assertThatThrownBy(limiter::setup).hasRootCauseInstanceOf(TimeoutException.class).hasStackTraceContaining("query logic cache");
                }

                otherThread.join();
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                assertThat(getZookeeperClient(limiter)).isNull();
            }

            @DisplayName("onRefresh()")
            @Test
            void onRefresh() throws Exception {
                // Start with a DISABLED limiter, which has no Zookeeper client.
                givenReadyLimiter(QueryLimiterMode.DISABLED);

                // Refresh to an ENFORCE configuration that needs a new Zookeeper client.
                SignallingZkClientBuilder builder = new SignallingZkClientBuilder(server.getConnectString());
                ApplicationContext context = mock(ApplicationContext.class);
                when(context.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class))
                                .thenReturn(createConfigWithBuilder(QueryLimiterMode.ENFORCE, builder));
                ReflectionTestUtils.setField(limiter, "applicationContext", context);
                server.stop();

                CompletableFuture<Void> refresh = CompletableFuture.runAsync(() -> limiter.onRefresh(RefreshLifecycle.COMPLETE));
                builder.awaitConnecting();

                // Requests continue to be served with the current DISABLED configuration while the client connects.
                assertTimeout(unblockedTimeout, () -> {
                    assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
                    assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
                });
                assertThat(refresh).isNotDone();

                // The refresh fails once the connect timeout elapses.
                assertThatThrownBy(refresh::join).hasRootCauseInstanceOf(TimeoutException.class);
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            @DisplayName("a query limit configuration update to a FAILED limiter")
            @Test
            void limitConfigurationUpdate() throws Exception {
                ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = mockPublisher();
                when(publisher.createListener(any())).thenReturn(mock(CloseableListener.class));

                // Fail setup with invalid limits, which closes the client connected for it.
                SignallingZkClientBuilder builder = new SignallingZkClientBuilder(server.getConnectString());
                QueryLimiterImplConfiguration config = createConfigWithBuilder(QueryLimiterMode.ENFORCE, builder);
                config.getLimitConfiguration().setDefaultUserQueryLimit(0);
                config.setLimitConfigPublisherConfiguration(createPublisherConfig("queryLimitConfig"));
                limiter = new QueryLimiterImpl();
                usePublisher(limiter, publisher);
                limiter.setConfiguration(config);
                assertThatThrownBy(limiter::setup).isInstanceOf(RuntimeException.class);
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
                assertThat(getZookeeperClient(limiter)).isNull();

                @SuppressWarnings("unchecked")
                ArgumentCaptor<Consumer<QueryLimitConfiguration>> captor = ArgumentCaptor.forClass(Consumer.class);
                verify(publisher).createListener(captor.capture());
                QueryLimitConfiguration validLimitConfig = new QueryLimitConfiguration();
                validLimitConfig.setDefaultUserQueryLimit(100);

                builder.expectConnecting();
                server.stop();
                CompletableFuture<Void> update = CompletableFuture.runAsync(() -> captor.getValue().accept(validLimitConfig));
                builder.awaitConnecting();

                // Another thread is not blocked while the update waits for the client to connect.
                assertTimeout(unblockedTimeout, () -> assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED));
                assertThat(update).isNotDone();

                // The update fails once the connect timeout elapses.
                // @formatter:off
                assertThatThrownBy(update::join)
                                .hasCauseInstanceOf(ConfigurationUpdateException.class)
                                .hasRootCauseInstanceOf(TimeoutException.class);
                // @formatter:on
                assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);
            }

            private QueryLimiterImplConfiguration createConfigWithBuilder(QueryLimiterMode mode, ZkClientBuilder builder) {
                QueryLimiterImplConfiguration config = createConfig(mode);
                config.setZkClientBuilder(builder);
                config.setZkClientConnectTimeout(CONNECT_TIMEOUT_SECONDS);
                config.setZkClientConnectTimeoutUnit(TimeUnit.SECONDS);
                return config;
            }
        }

        @DisplayName("closes a Zookeeper client connected during onRefresh() if the limiter is closed in the meantime")
        @Test
        void closesUnusedZkClientWhenClosedDuringRefresh() throws Exception {
            givenReadyLimiter(QueryLimiterMode.DISABLED);

            SignallingZkClientBuilder builder = new SignallingZkClientBuilder(server.getConnectString());
            QueryLimiterImplConfiguration refreshedConfig = createConfig(QueryLimiterMode.ENFORCE);
            refreshedConfig.setZkClientBuilder(builder);
            ApplicationContext context = mock(ApplicationContext.class);
            when(context.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class)).thenReturn(refreshedConfig);
            ReflectionTestUtils.setField(limiter, "applicationContext", context);

            // Hold the client while it connects, and close the limiter in the meantime.
            builder.holdConnecting();
            CompletableFuture<Void> refresh = CompletableFuture.runAsync(() -> limiter.onRefresh(RefreshLifecycle.COMPLETE));
            builder.awaitConnecting();
            limiter.close();
            builder.releaseConnecting();
            refresh.join();

            // The refresh did not use the client, and closed it.
            assertThat(builder.lastClient()).isNotNull();
            await().atMost(Duration.ofSeconds(10)).until(() -> builder.lastClient().getState() == CuratorFrameworkState.STOPPED);
            assertThat(getZookeeperClient(limiter)).isNull();
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);
        }

        @DisplayName("resumes normal operation after reconnecting")
        @Test
        void resumesAfterReconnect() throws Exception {
            givenReadyLimiterWithUserLimit(QueryLimiterMode.ENFORCE, 2);
            limiter.markActive("query-1", "user", "system", "logic");

            // While disconnected, limits are not checked and new queries are not tracked.
            givenServerStopped();
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            limiter.markActive("untracked-query", "user", "system", "logic");
            givenServerRestarted();

            // Queries started while disconnected do not count towards limits after reconnecting.
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
            limiter.markActive("query-2", "user", "system", "logic");
            assertThat(limiter.getActiveQueries()).containsExactlyInAnyOrder("query-1", "query-2");
            QueryLimiterResponse response = limiter.checkLimits("user", "system", "logic");
            assertThat(response.metLimit()).isTrue();
            assertThat(response.getMessage()).isEqualTo("User 'user' has reached limit of 2 running queries");
        }

        @DisplayName("stops counting queries marked inactive while disconnected after reconnecting")
        @Test
        void releasesQueriesMarkedInactiveWhileDisconnected() throws Exception {
            givenReadyLimiterWithUserLimit(QueryLimiterMode.ENFORCE, 1);
            limiter.markActive("query-1", "user", "system", "logic");
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isTrue();

            givenServerStopped();
            limiter.markInactive("query-1");
            givenServerRestarted();

            // The query's nodes are deleted in the background once Zookeeper is reachable, but the query no longer counts towards limits on this server even
            // before then.
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
        }

        private void givenReadyLimiter(QueryLimiterMode mode) {
            limiter = new QueryLimiterImpl();
            limiter.setConfiguration(createConfig(mode));
            limiter.setup();
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
        }

        private void givenReadyLimiterWithUserLimit(QueryLimiterMode mode, int defaultUserQueryLimit) {
            QueryLimiterImplConfiguration config = createConfig(mode);
            config.getLimitConfiguration().setDefaultSystemQueryLimit(100);
            config.getLimitConfiguration().setDefaultUserQueryLimit(defaultUserQueryLimit);
            limiter = new QueryLimiterImpl();
            limiter.setConfiguration(config);
            limiter.setup();
            assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
        }

        private void givenServerStopped() throws IOException {
            server.stop();
            if (getZookeeperClient(limiter) != null) {
                await().atMost(Duration.ofSeconds(30)).until(() -> !isZkConnected(limiter));
            }
        }

        private void givenServerRestarted() throws Exception {
            server.restart();
            await().atMost(Duration.ofSeconds(30)).until(() -> isZkConnected(limiter));
            // Wait for the query counts cache to be rebuilt after reconnecting, so that limit checks are not skipped.
            QueryCountsCache countsCache = getField(limiter, QueryCountsCache.class, "queryCountsCache");
            await().atMost(Duration.ofSeconds(30)).until(countsCache::isHealthy);
        }

        private boolean isZkConnected(QueryLimiterImpl limiter) {
            return ZkUtils.isConnected(getZookeeperClient(limiter));
        }
    }

    /**
     * Tests for {@link QueryLimiterImpl#checkLimits(String, String, String)}.
     */
    @DisplayName("Method checkLimits()")
    @Nested
    class CheckLimitsTests {

        private static final String userA = "cn=testuserA, c=us";
        private static final String userB = "cn=testuserB, c=us";
        private static final String system1 = "SYSTEM-01";
        private static final String system2 = "SYSTEM-02";
        private static final String tldQueryLogic = "TLDQueryLogic";
        private static final String eventQueryLogic = "EventQueryLogic";

        private final Map<String,QueryLimiterImpl> systemToLimiter = new HashMap<>();
        private QueryLimitConfiguration limitConfig;
        private QueryLimiterMode mode;

        @BeforeEach
        void setUp() {
            mode = QueryLimiterMode.ENFORCE;
        }

        @AfterEach
        void tearDown() {
            systemToLimiter.clear();
            limitConfig = null;
            mode = null;
        }

        @DisplayName("identifies a limit is not met")
        @Nested
        class LimitsNotMet {

            @DisplayName("when query limits are not enforced with query limiter mode")
            @ParameterizedTest(name = "{0}")
            @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"ENFORCE"})
            void limitsNotEnforced(QueryLimiterMode mode) throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(5);
                givenConfig(config);
                givenMode(mode);

                // Start five queries that would normally meet the default user query limit.
                startQueries(1, userA, system1, tldQueryLogic);
                startQueries(1, userA, system1, eventQueryLogic);
                startQueries(1, userA, system2, tldQueryLogic);
                startQueries(1, userA, system2, eventQueryLogic);
                startQueries(1, userA, system2, tldQueryLogic);

                // Verify limits are not enforced, and we get a response indicating no limit met.
                assertLimitNotMet(userA, system1, tldQueryLogic);
            }

            @DisplayName("when no queries are active")
            @Test
            void noActiveQueries() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(1);
                config.setDefaultUserQueryLimit(1);
                givenConfig(config);

                assertLimitNotMet(userA, system1, tldQueryLogic);
            }

            @DisplayName("when no default system limit is configured")
            @Test
            void noDefaultSystemLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultUserQueryLimit(5);
                givenConfig(config);

                // Start queries for several users on the same system, none of which meet the default user query limit.
                startQueries(4, userA, system1, tldQueryLogic);
                startQueries(4, userB, system1, eventQueryLogic);

                // Verify that no system limit is enforced.
                assertLimitNotMet(userA, system1, tldQueryLogic);
                assertLimitNotMet(userB, system1, eventQueryLogic);
            }
        }

        @DisplayName("identifies when a limit is met for")
        @Nested
        class LimitsMet {

            @DisplayName("the default max user query limit")
            @Test
            void defaultUserQueryLimitMet() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(5);
                givenConfig(config);

                startQueries(1, userA, system1, tldQueryLogic);
                startQueries(1, userA, system1, eventQueryLogic);
                startQueries(1, userA, system2, tldQueryLogic);
                startQueries(1, userA, system2, eventQueryLogic);

                // Verify that four active queries for the same user do not meet a limit.
                assertLimitNotMet(userA, system1, tldQueryLogic);

                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that after we've created five queries for the same user (across different servers and query logics), we have met a limit.
                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 5 running queries");
            }

            @DisplayName("the default system query limit")
            @Test
            void defaultSystemQueryLimitMet() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(8);
                config.setDefaultUserQueryLimit(5);
                givenConfig(config);

                startQueries(2, userA, system1, tldQueryLogic);
                startQueries(2, userA, system1, eventQueryLogic);
                startQueries(3, userB, system1, tldQueryLogic);

                // Verify that seven active queries for the same system do not meet a limit.
                assertLimitNotMet(userA, system1, tldQueryLogic);

                startQueries(1, userB, system1, tldQueryLogic);

                // Verify that after we've created eight queries for the same system (across different users and query logics), we have met a limit.
                assertLimitMet(userA, system1, tldQueryLogic, "System 'SYSTEM-01' has reached limit of 8 running queries");
            }

            @DisplayName("the default query logic group limit")
            @Test
            void defaultQueryLogicGroupLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(10);
                // Set a default limit of 3 TLDQueryLogic queries per user.
                config.setQueryLogicGroupConfigs(List.of(tldGroup(3)));
                givenConfig(config);

                startQueries(1, userA, system1, tldQueryLogic);
                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that two active TLDQueryLogics queries for userA do not meet a limit.
                assertLimitNotMet(userA, system1, tldQueryLogic);

                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that after we've created three queries for userA (across different servers), we have met a limit.
                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");

                // Verify that the user could still create queries for the EventQueryLogic.
                assertLimitNotMet(userA, system1, eventQueryLogic);
            }

            @DisplayName("a custom user query limit")
            @Test
            void customUserQueryLimitMet() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(5);

                // Set a custom limit of 8 queries for userA.
                UserLimitConfiguration userConfig = new UserLimitConfiguration();
                userConfig.setUserDn(userA);
                userConfig.setQueryLimit(8);
                config.setUserConfigs(List.of(userConfig));
                givenConfig(config);

                startQueries(3, userA, system1, tldQueryLogic);
                startQueries(4, userA, system2, eventQueryLogic);

                // Verify that seven active queries for userA do not meet a limit.
                assertLimitNotMet(userA, system1, tldQueryLogic);

                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that after we've created eight queries for userA (across different servers), we have met a limit.
                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 8 running queries");

                startQueries(5, userB, system1, eventQueryLogic);

                // Verify that userB, who has no custom limit, may not have more than 5 queries.
                assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 5 running queries");
            }

            @DisplayName("a custom user query logic group limit")
            @Test
            void customUserQueryLogicGroupLimitMet() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(10);
                // Set a default limit of 5 TLDQueryLogic queries per user.
                config.setQueryLogicGroupConfigs(List.of(tldGroup(5)));

                // Set a custom limit of 3 TLDQueryLogic queries for userA.
                UserLimitConfiguration userConfig = new UserLimitConfiguration();
                userConfig.setUserDn(userA);
                userConfig.setQueryLogicGroupLimits(Map.of("TLD", 3));
                config.setUserConfigs(List.of(userConfig));
                givenConfig(config);

                startQueries(1, userA, system1, tldQueryLogic);
                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that two active TLDQueryLogic queries for userA do not meet a limit.
                assertLimitNotMet(userA, system1, tldQueryLogic);

                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that after we've created three TLDQueryLogic queries for userA (across different servers), we have met a limit.
                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");

                // Verify that userB, who has no custom limit, may have up to 5 TLDQueryLogic queries.
                startQueries(4, userB, system1, tldQueryLogic);
                assertLimitNotMet(userB, system1, tldQueryLogic);

                startQueries(1, userB, system1, tldQueryLogic);
                assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 5 running queries for query logic group 'TLD'");
            }

            @DisplayName("a custom system query limit")
            @Test
            void customSystemQueryLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(25);

                // Set a limit of 10 queries for system2.
                SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
                systemConfig.setSystemPattern(system2);
                systemConfig.setQueryLimit(10);
                config.setSystemConfigs(List.of(systemConfig));
                givenConfig(config);

                startQueries(4, userA, system2, tldQueryLogic);
                startQueries(5, userB, system2, eventQueryLogic);

                // Verify that the nine active queries on system2 do not meet a limit.
                assertLimitNotMet(userA, system2, tldQueryLogic);

                startQueries(1, userA, system2, eventQueryLogic);

                // Verify that after we've created ten queries for system2 (across different users), we have met a limit.
                assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries");

                // Verify that system1 is not bound to the same limit as system2.
                startQueries(15, userB, system1, eventQueryLogic);
                assertLimitNotMet(userB, system1, tldQueryLogic);
            }

            @DisplayName("a custom system query logic group limit")
            @Test
            void customSystemQueryLogicGroupLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(50);
                // Set a default limit of 20 TLDQueryLogic queries per user.
                config.setQueryLogicGroupConfigs(List.of(tldGroup(20)));

                // Set a limit of 10 TLDQueryLogic queries for system2.
                SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
                systemConfig.setSystemPattern(system2);
                systemConfig.setQueryLogicGroupLimits(Map.of("TLD", 10));
                config.setSystemConfigs(List.of(systemConfig));
                givenConfig(config);

                startQueries(4, userA, system2, tldQueryLogic);
                startQueries(5, userB, system2, tldQueryLogic);

                // Verify that nine active TLDQueryLogic queries for system2 do not meet a limit.
                assertLimitNotMet(userA, system2, tldQueryLogic);

                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that after we've created ten TLDQueryLogic queries on system2 (across different users), we have met a limit.
                assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries for query logic group 'TLD'");

                // Verify that system1, which has no custom limit, will not enforce any system-wide limits for TLDQueryLogic queries. TLDQueryLogic query limits
                // outside system2 only apply to individual users. Create enough queries for userA and userB to reach their individual limits.
                startQueries(15, userA, system1, tldQueryLogic);
                startQueries(15, userB, system1, tldQueryLogic);

                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
                assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
            }

            /**
             * Verify that even if a system does not count against the user query limit, the system meeting a custom query limit results in a met limit
             * response.
             */
            @DisplayName("a custom system (that does not count against user limits) query limit")
            @Test
            void customSystemQueryLimitWhereSystemDoesNotCountAgainstUserLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(25);

                // Set a limit of 10 queries for system2.
                SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
                systemConfig.setSystemPattern(system2);
                systemConfig.setQueryLimit(10);
                systemConfig.setCountsAgainstUserLimit(false);
                config.setSystemConfigs(List.of(systemConfig));
                givenConfig(config);

                startQueries(4, userA, system2, tldQueryLogic);
                startQueries(5, userB, system2, eventQueryLogic);

                // Verify that the nine active queries on system2 do not meet a limit.
                assertLimitNotMet(userA, system2, tldQueryLogic);

                startQueries(1, userA, system2, eventQueryLogic);

                // Verify that after we've created ten queries for system2 (across different users), we have met a limit.
                assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries");

                // Verify that system1 is not bound to the same limit as system2.
                startQueries(15, userB, system1, eventQueryLogic);
                assertLimitNotMet(userB, system1, tldQueryLogic);
            }

            /**
             * Verify that even if a system does not count against the user query limit, the system meeting a custom query logic group limit results in a met
             * limit response.
             */
            @DisplayName("a custom system (that does not count against user limits) query logic group limit")
            @Test
            void customSystemQueryLogicGroupLimitWhereSystemDoesNotCountAgainstUserLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(50);
                // Set a default limit of 20 TLDQueryLogic queries per user.
                config.setQueryLogicGroupConfigs(List.of(tldGroup(20)));

                // Set a limit of 10 TLDQueryLogic queries for system2.
                SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
                systemConfig.setSystemPattern(system2);
                systemConfig.setCountsAgainstUserLimit(false);
                systemConfig.setQueryLogicGroupLimits(Map.of("TLD", 10));
                config.setSystemConfigs(List.of(systemConfig));
                givenConfig(config);

                startQueries(4, userA, system2, tldQueryLogic);
                startQueries(5, userB, system2, tldQueryLogic);

                // Verify that nine active TLDQueryLogic queries for system2 do not meet a limit.
                assertLimitNotMet(userA, system2, tldQueryLogic);

                startQueries(1, userA, system2, tldQueryLogic);

                // Verify that after we've created ten TLDQueryLogic queries on system2 (across different users), we have met a limit.
                assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries for query logic group 'TLD'");

                // Create 19 queries on system1 for each user. We should still be under the TLDQueryLogic limit since the system2 queries do not count against
                // the user limit.
                startQueries(19, userA, system1, tldQueryLogic);
                startQueries(19, userB, system1, tldQueryLogic);

                assertLimitNotMet(userA, system1, tldQueryLogic);
                assertLimitNotMet(userB, system1, tldQueryLogic);

                // Create the 20th TLDQueryLogic query for each user on system1. This should meet the limit.
                startQueries(1, userA, system1, tldQueryLogic);
                startQueries(1, userB, system1, tldQueryLogic);

                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
                assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
            }

            /**
             * Verify that if a system does not count against the user query limit, it does not count towards any limits other than the query limit and any
             * custom query logic group limits specified for the system.
             */
            @DisplayName("a system that does not count towards user limits")
            @Test
            void systemThatDoesNotCountAgainstUserLimit() throws Exception {
                QueryLimitConfiguration config = new QueryLimitConfiguration();
                config.setDefaultSystemQueryLimit(100);
                config.setDefaultUserQueryLimit(20);
                // Set a default limit of 10 TLDQueryLogic queries per user.
                config.setQueryLogicGroupConfigs(List.of(tldGroup(10)));

                // Establish that system2 does not count against the user query limit.
                SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
                systemConfig.setSystemPattern(system2);
                systemConfig.setCountsAgainstUserLimit(false);
                config.setSystemConfigs(List.of(systemConfig));
                givenConfig(config);

                // Verify that after creating 25 TLDQueryLogic queries on system2, we do not meet any limits since system2 does not count towards user limits.
                startQueries(25, userA, system2, tldQueryLogic);

                assertLimitNotMet(userA, system1, tldQueryLogic);
                assertLimitNotMet(userA, system2, tldQueryLogic);

                // Verify that after creating 10 TLDQueryLogic queries on system1 for userA, we meet the TLDQueryLogic limit.
                startQueries(10, userA, system1, tldQueryLogic);

                assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 10 running queries for query logic group 'TLD'");
            }
        }

        private QueryLogicGroupLimitConfiguration tldGroup(int limit) {
            QueryLogicGroupLimitConfiguration groupLimitConfig = new QueryLogicGroupLimitConfiguration();
            groupLimitConfig.setGroupName("TLD");
            groupLimitConfig.setQueryLogicPattern("TLDQueryLogic");
            groupLimitConfig.setQueryLimit(limit);
            return groupLimitConfig;
        }

        private QueryLimiterImpl getLimiter(String system) {
            if (this.systemToLimiter.containsKey(system)) {
                return this.systemToLimiter.get(system);
            } else {
                QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
                config.setMode(this.mode);
                config.setZkClientBuilder(new ZkClientBuilder().setConnectString(server.getConnectString()));
                config.setLimitConfiguration(this.limitConfig);

                QueryLimiterImpl limiter = new QueryLimiterImpl();
                limiter.setConfiguration(config);
                limiter.setup();
                this.systemToLimiter.put(system, limiter);
                return limiter;
            }
        }

        private List<String> startQueries(int numQueries, String userDn, String system, String queryLogic) throws Exception {
            List<String> queryIds = new ArrayList<>(numQueries);
            QueryLimiterImpl limiter = getLimiter(system);
            for (int i = 0; i < numQueries; i++) {
                String queryId = UUID.randomUUID().toString();
                limiter.markActive(queryId, userDn, system, queryLogic);
                queryIds.add(queryId);
            }
            // The limiter that started the queries reflects them immediately. Each other limiter acts as a separate server, and only learns of the queries
            // from Zookeeper events, so wait for them to reflect the queries too. The query counts cache is null when the limiter is disabled.
            QueryCountsCache countsCache = getField(limiter, QueryCountsCache.class, "queryCountsCache");
            if (countsCache != null) {
                int expectedSystemQueries = countsCache.getTotalSystemQueries(system);
                for (QueryLimiterImpl otherLimiter : systemToLimiter.values()) {
                    QueryCountsCache otherCountsCache = getField(otherLimiter, QueryCountsCache.class, "queryCountsCache");
                    await().atMost(Duration.ofSeconds(10)).until(() -> otherCountsCache.getTotalSystemQueries(system) == expectedSystemQueries);
                }
            }
            return queryIds;
        }

        private void assertLimitNotMet(String userDn, String system, String queryLogic) throws Exception {
            QueryLimiterImpl limiter = getLimiter(system);
            QueryLimiterResponse response = limiter.checkLimits(userDn, system, queryLogic);
            assertThat(response.getMessage()).isNull();
            assertThat(response.metLimit()).isFalse();
        }

        private void assertLimitMet(String userDn, String system, String queryLogic, String message) throws Exception {
            QueryLimiterImpl limiter = getLimiter(system);
            QueryLimiterResponse response = limiter.checkLimits(userDn, system, queryLogic);
            assertThat(response.getMessage()).isEqualTo(message);
            assertThat(response.metLimit()).isTrue();
        }

        private void givenConfig(QueryLimitConfiguration config) {
            this.limitConfig = config;
        }

        private void givenMode(QueryLimiterMode mode) {
            this.mode = mode;
        }
    }

    private LimitProvider getLimitProvider(QueryLimiterImpl limiter) {
        return getField(limiter, LimitProvider.class, "limitProvider");
    }

    private CuratorFramework getZookeeperClient(QueryLimiterImpl limiter) {
        return getField(limiter, CuratorFramework.class, "zkClient");
    }

    private QueryHeartbeatCache getHeartbeatCache(QueryLimiterImpl limiter) {
        return getField(limiter, QueryHeartbeatCache.class, "heartbeatCache");
    }

    private ActiveQueryTracker getActiveQueryTracker(QueryLimiterImpl limiter) {
        return getField(limiter, ActiveQueryTracker.class, "activeQueryTracker");
    }

    private CloseableListener getLimitConfigUpdateListener(QueryLimiterImpl limiter) {
        return getField(getPublisherManager(limiter), CloseableListener.class, "listener");
    }

    private ZkPojoPublisherImpl<?> getLimitConfigPublisher(QueryLimiterImpl limiter) {
        return getField(getPublisherManager(limiter), ZkPojoPublisherImpl.class, "publisher");
    }

    private static LimitConfigPublisherManager getPublisherManager(QueryLimiterImpl limiter) {
        return (LimitConfigPublisherManager) ReflectionTestUtils.getField(limiter, "limitConfigPublisherManager");
    }

    /**
     * Create a mock publisher that, like the real publisher, returns the configuration supplied to it from {@link ZkPojoPublisherImpl#getConfiguration()}.
     */
    @SuppressWarnings("unchecked")
    private static ZkPojoPublisherImpl<QueryLimitConfiguration> mockPublisher() {
        ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = mock(ZkPojoPublisherImpl.class);
        AtomicReference<ZkPojoPublisherConfiguration> publisherConfig = new AtomicReference<>();
        doAnswer(invocation -> {
            publisherConfig.set(invocation.getArgument(0));
            return null;
        }).when(publisher).setConfiguration(any());
        when(publisher.getConfiguration()).thenAnswer(invocation -> publisherConfig.get());
        return publisher;
    }

    /**
     * Make the limiter use the given publisher whenever it creates a new limit configuration publisher.
     */
    private static void usePublisher(QueryLimiterImpl limiter, ZkPojoPublisherImpl<QueryLimitConfiguration> publisher) {
        Supplier<ZkPojoPublisherImpl<QueryLimitConfiguration>> factory = () -> publisher;
        ReflectionTestUtils.setField(getPublisherManager(limiter), "publisherFactory", factory);
    }

    private <T> T getField(Object source, Class<T> clazz, String fieldName) {
        try {
            Field field = source.getClass().getDeclaredField(fieldName);
            field.setAccessible(true);
            return clazz.cast(field.get(source));
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * A {@link ZkClientBuilder} that signals when a client starts connecting, and records the last client it created. {@link #duplicate()} returns this same
     * instance so that the limiter's copies of its configuration use it.
     */
    private static class SignallingZkClientBuilder extends ZkClientBuilder {

        private volatile CountDownLatch connecting = new CountDownLatch(1);
        private volatile CountDownLatch proceed;
        private volatile CuratorFramework lastClient;

        private SignallingZkClientBuilder(String connectString) {
            setConnectString(connectString);
        }

        @Override
        public ZkClientBuilder duplicate() {
            return this;
        }

        @Override
        public CuratorFramework build() throws Exception {
            CuratorFramework client = super.build();
            lastClient = client;
            return client;
        }

        @Override
        public CuratorFramework buildAndStart(int maxWaitTime, TimeUnit timeUnit) throws Exception {
            connecting.countDown();
            CuratorFramework client = super.buildAndStart(maxWaitTime, timeUnit);
            CountDownLatch proceed = this.proceed;
            if (proceed != null) {
                assertThat(proceed.await(30, TimeUnit.SECONDS)).isTrue();
            }
            return client;
        }

        /**
         * Hold clients after they connect until {@link #releaseConnecting()} is called.
         */
        private void holdConnecting() {
            proceed = new CountDownLatch(1);
        }

        private void releaseConnecting() {
            proceed.countDown();
        }

        /**
         * Reset the signal, so that {@link #awaitConnecting()} waits for the next client to start connecting.
         */
        private void expectConnecting() {
            connecting = new CountDownLatch(1);
        }

        private void awaitConnecting() throws InterruptedException {
            assertThat(connecting.await(30, TimeUnit.SECONDS)).isTrue();
        }

        private CuratorFramework lastClient() {
            return lastClient;
        }
    }

    private QueryLimiterImplConfiguration createConfig(QueryLimiterMode mode) {
        QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
        limitConfig.setDefaultUserQueryLimit(100);
        limitConfig.setInternalCacheMaxSize(200);

        QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
        config.setMode(mode);
        config.setLimitConfiguration(limitConfig);
        config.setZkClientBuilder(new ZkClientBuilder().setConnectString(server.getConnectString()));

        return config;
    }

    /**
     * Create a configuration with a limit configuration publisher configuration, so that the limiter creates a publisher when activated.
     */
    private QueryLimiterImplConfiguration createConfigWithPublisher(QueryLimiterMode mode) {
        return createConfigWithPublisher(mode, "queryLimitConfig");
    }

    private QueryLimiterImplConfiguration createConfigWithPublisher(QueryLimiterMode mode, String publisherNamespace) {
        QueryLimiterImplConfiguration config = createConfig(mode);
        config.setLimitConfigPublisherConfiguration(createPublisherConfig(publisherNamespace));
        return config;
    }

    private ZkPojoPublisherConfiguration createPublisherConfig(String namespace) {
        ZkPojoPublisherConfiguration publisherConfig = new ZkPojoPublisherConfiguration();
        publisherConfig.setNamespace(namespace);
        publisherConfig.setZkClientBuilder(new ZkClientBuilder().setConnectString(server.getConnectString()));
        return publisherConfig;
    }
}
