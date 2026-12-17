package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

import javax.ejb.Local;
import javax.ejb.LocalBean;
import javax.enterprise.event.Event;
import javax.enterprise.event.Observes;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.support.FileSystemXmlApplicationContext;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.configuration.ConfigurationBean;
import datawave.configuration.ConfigurationEvent;
import datawave.configuration.RefreshEvent;
import datawave.configuration.RefreshLifecycle;
import datawave.configuration.spring.ThreadSafeClassPathXmlApplicationContext;
import datawave.core.common.zookeeper.CloseableListener;
import datawave.core.common.zookeeper.ZkPojoPublisherImpl;

/**
 * Test coverage for verifying behavior when Spring CDI beans are refreshed and the refresh event is captured via
 * {@link QueryLimiterImpl#onRefresh(RefreshLifecycle)}.
 */
class QueryLimiterRefreshTest {

    private static final String DEFAULT_PUBLISHER_NAMESPACE = "queryLimitConfig";
    private static final EnumSet<QueryLimiterMode> nonDisabledModes = EnumSet.complementOf(EnumSet.of(QueryLimiterMode.DISABLED));

    @TempDir
    private Path directory;

    private TestingServer server;
    private FileSystemXmlApplicationContext context;
    private QueryLimiterImpl limiter;
    private ConfigurationBean configuration;

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        context = new FileSystemXmlApplicationContext();
        context.setConfigLocation(directory.resolve("limiter.xml").toUri().toString());
        limiter = new QueryLimiterImpl();
    }

    @AfterEach
    void tearDown() throws Exception {
        try {
            limiter.close();
        } finally {
            try {
                context.close();
            } finally {
                server.close();
            }
        }
    }

    @DisplayName("Applies updated limits without dropping queries")
    @Test
    void appliesUpdatedUserAndSystemLimitsWithoutDroppingQueries() throws Exception {
        // Start up the limiter that will enforce limits, and track a query.
        start(QueryLimiterMode.ENFORCE, 1, 10);
        limiter.markActive("query", "user", "system", "logic");

        // Obtain internal fields for comparison.
        CuratorFramework client = client();
        QueryHeartbeatCache cache = cache();
        ActiveQueryTracker tracker = tracker();
        LimitProvider limitProvider = limitProvider();
        CloseableListener listener = listener();
        QueryHeartbeat heartbeat = cache.get("query");

        // Verify we meet a limit based on the user limit.
        awaitLimitMet();
        assertThat(listener.isClosed()).isFalse();

        // Refresh the limiter with new limits.
        refresh(QueryLimiterMode.ENFORCE, 2, 10);

        // Verify we do not meet any limits now.
        assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();

        // The zookeeper client, heartbeat cache, and active query tracker should not have been recreated.
        assertThat(client()).isSameAs(client);
        assertThat(cache()).isSameAs(cache);
        assertThat(tracker()).isSameAs(tracker);

        // The query heartbeat should be unaffected.
        assertThat(cache.get("query")).isSameAs(heartbeat);

        // Verify the limit provider was recreated.
        assertThat(limitProvider()).isNotSameAs(limitProvider);

        // Verify the query limit update listener was kept and is still listening for updates, since the publisher configuration did not change.
        assertThat(listener()).isSameAs(listener);
        assertThat(listener.isClosed()).isFalse();

        // Refresh again with a smaller system limit. Verify we now meet the system limit.
        refresh(QueryLimiterMode.ENFORCE, 10, 1);
        QueryLimiterResponse response = awaitLimitMet();
        assertThat(response.getMessage()).contains("System 'system'");
        assertThat(limiter.getActiveQueries()).containsExactly("query");
    }

    static Stream<Arguments> nonDisabledCombos() {
        List<Arguments> arguments = new ArrayList<>();
        for (QueryLimiterMode initialMode : nonDisabledModes) {
            for (QueryLimiterMode refreshMode : nonDisabledModes) {
                arguments.add(Arguments.of(initialMode, refreshMode));
            }
        }
        return arguments.stream();
    }

    @DisplayName("Preserves heartbeats with")
    @ParameterizedTest(name = "initial mode {0}, refreshed mode {1}")
    @MethodSource("nonDisabledCombos")
    void preservesHeartbeatsAcrossTrackingModeRefreshes(QueryLimiterMode initialMode, QueryLimiterMode refreshedMode) throws Exception {
        // Start up the limiter in the initial mode, and track a query.
        start(initialMode, 1, 10);
        limiter.markActive("query", "user", "system", "logic");

        // Obtain internal fields for comparison.
        CuratorFramework client = client();
        QueryHeartbeatCache cache = cache();
        ActiveQueryTracker tracker = tracker();
        LimitProvider limitProvider = limitProvider();
        CloseableListener listener = listener();
        QueryHeartbeat heartbeat = cache.get("query");

        // Refresh the limiter with the new mode.
        refresh(refreshedMode, 1, 10);

        // The zookeeper client, heartbeat cache, and active query tracker should not have been recreated.
        assertThat(client()).isSameAs(client);
        assertThat(cache()).isSameAs(cache);
        assertThat(tracker()).isSameAs(tracker);

        // The limit provider should have been recreated. The limit update listener should have been kept, since the publisher configuration did not change.
        assertThat(limitProvider()).isNotSameAs(limitProvider);
        assertThat(listener()).isSameAs(listener);

        // The query heartbeat should be unaffected.
        assertThat(cache.get("query")).isSameAs(heartbeat);

        // The Zookeeper client should be in a started state.
        assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);

        // We should meet a limit if the new mode is ENFORCE.
        assertLimitMet(refreshedMode == QueryLimiterMode.ENFORCE);

        // After tracking a new query, we should get back both the new query and the query created before the refresh.
        limiter.markActive("another-query", "user", "system", "logic");
        assertThat(limiter.getActiveQueries()).containsExactlyInAnyOrder("query", "another-query");
    }

    @DisplayName("Initializes tracking when mode changes from DISABLED to")
    @ParameterizedTest(name = "{0} after refresh")
    @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
    void initializesTrackingWhenEnabledByRefresh(QueryLimiterMode mode) throws Exception {
        // Start the limiter in the DISABLED mode.
        start(QueryLimiterMode.DISABLED, 1, 10);

        // Track a query. This should do nothing.
        limiter.markActive("untracked-query", "user", "system", "logic");

        // Verify that the internal fields are null.
        assertThat(client()).isNull();
        assertThat(cache()).isNull();
        assertThat(listener()).isNull();
        assertThat(limitProvider()).isNull();
        assertThat(listener()).isNull();

        // Refresh the limiter with the new non-DISABLED mode.
        refresh(mode, 1, 10);

        // Verify that the internal fields are not null.
        assertThat(client()).isNotNull();
        assertThat(cache()).isNotNull();
        assertThat(listener()).isNotNull();
        assertThat(limitProvider()).isNotNull();
        assertThat(listener()).isNotNull();

        // Track a new query.
        limiter.markActive("tracked-query", "user", "system", "logic");

        // Verify the limiter is now in a READY state.
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
        // Verify that when we get back the active queries, we do NOT have the query that was tracked when the limiter was disabled.
        assertThat(limiter.getActiveQueries()).containsExactly("tracked-query");
        // We should meet a limit if the new mode is ENFORCE.
        assertLimitMet(mode == QueryLimiterMode.ENFORCE);
    }

    @DisplayName("Re-enables tracking when mode changes from")
    @ParameterizedTest(name = "{0} to DISABLED and back after refreshes")
    @EnumSource(value = QueryLimiterMode.class, mode = EnumSource.Mode.EXCLUDE, names = {"DISABLED"})
    void closesTrackingWhenDisabledAndReInitializesWhenEnabled(QueryLimiterMode mode) throws Exception {
        // Start the limiter in the given mode, and track a query.
        start(mode, 1, 10);
        limiter.markActive("query", "user", "system", "logic");

        // Obtain internal fields for comparison.
        LimitProvider limitProvider = limitProvider();
        CuratorFramework client = client();
        QueryHeartbeatCache cache = cache();
        CloseableListener listener = listener();
        ActiveQueryTracker tracker = tracker();
        QueryHeartbeat heartbeat = cache.get("query");
        ScheduledExecutorService executor = (ScheduledExecutorService) ReflectionTestUtils.getField(cache, "cleanupExecutor");

        // Refresh the limiter, now with a DISABLED mode.
        refresh(QueryLimiterMode.DISABLED, 1, 10);

        // Verify the Zookeeper client was stopped.
        assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STOPPED);
        // Verify the heartbeat cache executor service was shut down.
        assertThat(executor.isTerminated()).isTrue();
        // Verify the heartbeat was stopped.
        assertThat(heartbeat.isStopped()).isTrue();
        // Verify the limit update listener was closed.
        assertThat(listener.isClosed()).isTrue();

        // Verify that internally, the client resources were nullified.
        assertThat(client()).isNull();
        assertThat(cache()).isNull();
        assertThat(limitProvider()).isNull();
        assertThat(listener()).isNull();
        assertThat(tracker()).isNull();

        // Verify that the limiter is in a valid, READY state.
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);

        // Verify that attempting to track a new query does nothing.
        limiter.markActive("untracked-query", "user", "system", "logic");
        assertThat(limiter.getActiveQueries()).isEmpty();
        assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();

        // Refresh the limiter again, reverting to the original mode.
        refresh(mode, 1, 10);

        // Verify the internal fields were recreated.
        assertThat(client()).isNotSameAs(client);
        assertThat(cache()).isNotSameAs(cache);
        assertThat(limitProvider()).isNotSameAs(limitProvider);
        assertThat(tracker()).isNotSameAs(tracker);
        assertThat(listener()).isNotSameAs(listener);

        // Verify no old queries were somehow retained.
        assertThat(limiter.getActiveQueries()).isEmpty();

        // Track a new query and verify that it is the only active query returned by the limiter.
        limiter.markActive("resumed-query", "user", "system", "logic");
        assertThat(limiter.getActiveQueries()).containsExactly("resumed-query");
    }

    @DisplayName("Retains tracked queries after failed refresh due to invalid limits")
    @Test
    void recoversFromInvalidRefreshWithoutLosingTrackedQueries() throws Exception {
        // Start the limiter that will enforce limits, and track a query.
        start(QueryLimiterMode.ENFORCE, 1, 10);
        limiter.markActive("query", "user", "system", "logic");

        // Obtain internal fields for comparison.
        CuratorFramework client = client();
        QueryHeartbeatCache cache = cache();
        ActiveQueryTracker tracker = tracker();
        LimitProvider limitProvider = limitProvider();
        CloseableListener listener = listener();

        // Refresh the limiter, using a user limit that will fail validation due to being less than 1.
        assertThatThrownBy(() -> refresh(QueryLimiterMode.ENFORCE, 0, 10)).hasRootCauseInstanceOf(IllegalArgumentException.class);

        // Verify the limiter is in a FAILED state.
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);

        // Verify the Zookeeper client was not closed.
        assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);
        // Verify the heartbeat was not closed.
        assertThat(cache.get("query")).isNotNull();
        // Verify the listener was kept, so that a published configuration can recover the limiter.
        assertThat(listener()).isSameAs(listener);
        assertThat(listener.isClosed()).isFalse();

        // Verify the limit provider is null, and was unable to be recreated due to the validation error.
        assertThat(limitProvider()).isNull();

        // Refresh the limiter again, this time with valid limits.
        refresh(QueryLimiterMode.ENFORCE, 1, 10);

        // Verify the zookeeper client, heartbeat cache, and active query tracker were not recreated.
        assertThat(client()).isSameAs(client);
        assertThat(cache()).isSameAs(cache);
        assertThat(tracker()).isSameAs(tracker);
        assertThat(limitProvider()).isNotNull().isNotSameAs(limitProvider);
        assertThat(listener()).isSameAs(listener);

        // Verify the limiter is in a READY state.
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);

        // Verify that the original query will meet the user limit.
        awaitLimitMet();
    }

    @DisplayName("Retains tracked queries after failed refresh due to null mode")
    @Test
    void rejectsNullModeOnRefreshWithoutDroppingTrackedQueries() throws Exception {
        // Start the limiter that will enforce limits, and track a new query.
        start(QueryLimiterMode.ENFORCE, 1, 10);
        limiter.markActive("query", "user", "system", "logic");

        CuratorFramework client = client();

        // Update the limiter bean to have a null mode.
        context.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class).setMode(null);

        // Refresh the limiter, which should fail due to the null mode.
        assertThatThrownBy(() -> limiter.onRefresh(RefreshLifecycle.COMPLETE)).hasRootCauseInstanceOf(NullPointerException.class)
                        .hasRootCauseMessage("Limiter mode cannot be null");

        // Verify that the limiter is in a FAILED state.
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.FAILED);

        // Verify that the Zookeeper client was not closed.
        assertThat(client.getState()).isEqualTo(CuratorFrameworkState.STARTED);

        // Verify the query heartbeat is unaffected.
        assertThat(cache().get("query")).isNotNull();

        // Refresh the limiter, this time with a valid mode.
        refresh(QueryLimiterMode.ENFORCE, 1, 10);

        // Verify the Zookeeper client was not recreated.
        assertThat(client()).isSameAs(client);

        // Verify the original query counts against limits.
        awaitLimitMet();
    }

    @DisplayName("External Spring Bean mutations do not affect limiter configurations")
    @Test
    void keepsAppliedConfigurationIndependentOfSpringBeanMutations() throws Exception {
        // Start up the limiter, and track a new query.
        start(QueryLimiterMode.ENFORCE, 1, 10);
        limiter.markActive("query", "user", "system", "logic");

        // Refresh the limiter.
        refresh(QueryLimiterMode.ENFORCE, 1, 10);

        // Get the limiter configuration that was supplied in the latest refresh. Modify it.
        QueryLimiterImplConfiguration springConfig = context.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class);
        springConfig.setMode(QueryLimiterMode.DISABLED);
        springConfig.getLimitConfiguration().setDefaultUserQueryLimit(10);

        // Verify that limiter's internal configurations were not modified.
        awaitLimitMet();
        assertThat(limiter.getActiveQueries()).containsExactly("query");
    }

    @DisplayName("Replaces the limit configuration publisher only when its configuration changes")
    @Test
    void replacesPublisherOnlyWhenItsConfigurationChanges() throws Exception {
        start(QueryLimiterMode.ENFORCE, 1, 10);
        ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = publisher();
        CloseableListener listener = listener();
        assertThat(publisher).isNotNull();
        assertThat(publisherClient(publisher)).isNotNull();

        // A refresh with the same publisher configuration keeps the publisher and its listener.
        refresh(QueryLimiterMode.ENFORCE, 2, 10);
        assertThat(publisher()).isSameAs(publisher);
        assertThat(listener()).isSameAs(listener);

        // A refresh with a different publisher configuration replaces the publisher and its listener, and shuts down the old publisher.
        refresh(QueryLimiterMode.ENFORCE, 2, 10, "otherNamespace");
        assertThat(publisher()).isNotNull().isNotSameAs(publisher);
        assertThat(publisherClient(publisher())).isNotNull();
        assertThat(listener()).isNotNull().isNotSameAs(listener);
        assertThat(listener.isClosed()).isTrue();
        assertThat(publisherClient(publisher)).isNull();
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);

        // Closing the limiter shuts down the current publisher.
        ZkPojoPublisherImpl<QueryLimitConfiguration> replacement = publisher();
        limiter.close();
        assertThat(publisher()).isNull();
        assertThat(publisherClient(replacement)).isNull();
    }

    @DisplayName("Shuts down the limit configuration publisher before replacing it when the namespace is unchanged")
    @Test
    void replacesPublisherWithSameNamespace() throws Exception {
        start(QueryLimiterMode.ENFORCE, 1, 10);
        ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = publisher();
        CloseableListener listener = listener();
        assertThat(lockHeld(publisher)).isTrue();

        // A refresh that changes the publisher configuration, but not its namespace, replaces the publisher. The new publisher can only acquire the namespace
        // lock because the old publisher was shut down first.
        writeConfiguration(QueryLimiterMode.ENFORCE, 1, 10, DEFAULT_PUBLISHER_NAMESPACE, "<property name='zkCacheInitializationTimeout' value='20'/>");
        configuration.refreshInternal();

        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.READY);
        assertThat(publisher()).isNotNull().isNotSameAs(publisher);
        assertThat(publisher().getConfiguration().getNamespace()).isEqualTo(DEFAULT_PUBLISHER_NAMESPACE);
        assertThat(lockHeld(publisher())).isTrue();
        assertThat(listener()).isNotNull().isNotSameAs(listener);
        assertThat(listener.isClosed()).isTrue();
        assertThat(publisherClient(publisher)).isNull();
    }

    @DisplayName("Refresh does not reactivate limiter after limiter is closed")
    @Test
    void ignoresRefreshInitiationAndDoesNotReactivateAfterClose() throws Exception {
        // Verify that a refresh lifecycle of INITIATED is ignored when refreshing the limiter.
        limiter.onRefresh(RefreshLifecycle.INITIATED);
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.UNINITIALIZED);

        // Start the limiter in DISABLED mode.
        start(QueryLimiterMode.DISABLED, 1, 10);
        // Close the limiter.
        limiter.close();

        // Refresh the limiter, this time in a manner that will result in the lifecycle COMPLETE.
        refresh(QueryLimiterMode.ENFORCE, 1, 10);

        // Verify that the limiter was not reactivated.
        assertThat(limiter.getState()).isEqualTo(QueryLimiterImpl.State.CLOSED);
        assertThat(client()).isNull();
        assertThat(cache()).isNull();
        assertThat(listener()).isNull();
        assertThat(tracker()).isNull();
        assertThat(limitProvider()).isNull();
    }

    @Test
    void exposesObserverThroughAnEjbBusinessView() throws Exception {
        Method observer = QueryLimiterImpl.class.getMethod("onRefresh", RefreshLifecycle.class);
        assertThat(observer.getParameters()[0].isAnnotationPresent(Observes.class)).isTrue();
        assertThat(QueryLimiterImpl.class.isAnnotationPresent(LocalBean.class)).isTrue();
        assertThat(QueryLimiterImpl.class.getAnnotation(Local.class).value()).contains(QueryLimiter.class);
    }

    /**
     * Wait for the limiter to report that a limit was met, since the query counts cache is updated asynchronously when query nodes change or limits are
     * refreshed.
     *
     * @return the response that met the limit
     */
    private QueryLimiterResponse awaitLimitMet() throws Exception {
        return await("Limit met").atMost(Duration.ofSeconds(10)).until(() -> limiter.checkLimits("user", "system", "logic"), QueryLimiterResponse::metLimit);
    }

    /**
     * If a limit is expected to be met, wait for the limiter to report it. Otherwise, verify that no limit is met.
     */
    private void assertLimitMet(boolean expected) throws Exception {
        if (expected) {
            awaitLimitMet();
        } else {
            assertThat(limiter.checkLimits("user", "system", "logic").metLimit()).isFalse();
        }
    }

    @SuppressWarnings("unchecked")
    private void start(QueryLimiterMode mode, int userLimit, int systemLimit) throws Exception {
        writeConfiguration(mode, userLimit, systemLimit);
        context.refresh();
        ConfigurableApplicationContext applicationContext = new ThreadSafeClassPathXmlApplicationContext(context, new ReentrantReadWriteLock());
        ReflectionTestUtils.setField(limiter, "applicationContext", applicationContext);
        ReflectionTestUtils.setField(limiter, "config", context.getBean("queryLimiterConfig"));
        limiter.setup();

        configuration = new ConfigurationBean();
        Event<ConfigurationEvent> configurationEvents = mock(Event.class);
        doAnswer(invocation -> {
            applicationContext.refresh();
            return null;
        }).when(configurationEvents).fire(any(ConfigurationEvent.class));
        Event<RefreshEvent> refreshEvents = mock(Event.class);
        Event<RefreshLifecycle> lifecycleEvents = mock(Event.class);
        doAnswer(invocation -> {
            limiter.onRefresh(invocation.getArgument(0, RefreshLifecycle.class));
            return null;
        }).when(lifecycleEvents).fire(any(RefreshLifecycle.class));
        ReflectionTestUtils.setField(configuration, "configurationEvent", configurationEvents);
        ReflectionTestUtils.setField(configuration, "refreshEvent", refreshEvents);
        ReflectionTestUtils.setField(configuration, "refreshLifecycleEvent", lifecycleEvents);
    }

    private void refresh(QueryLimiterMode mode, int userLimit, int systemLimit) throws Exception {
        refresh(mode, userLimit, systemLimit, DEFAULT_PUBLISHER_NAMESPACE);
    }

    private void refresh(QueryLimiterMode mode, int userLimit, int systemLimit, String publisherNamespace) throws Exception {
        writeConfiguration(mode, userLimit, systemLimit, publisherNamespace);
        configuration.refreshInternal();
    }

    private void writeConfiguration(QueryLimiterMode mode, int userLimit, int systemLimit) throws Exception {
        writeConfiguration(mode, userLimit, systemLimit, DEFAULT_PUBLISHER_NAMESPACE);
    }

    private void writeConfiguration(QueryLimiterMode mode, int userLimit, int systemLimit, String publisherNamespace) throws Exception {
        writeConfiguration(mode, userLimit, systemLimit, publisherNamespace, "");
    }

    /**
     * Write the limiter's Spring configuration, adding the given XML properties to the publisher configuration bean.
     */
    private void writeConfiguration(QueryLimiterMode mode, int userLimit, int systemLimit, String publisherNamespace, String publisherProperties)
                    throws Exception {
        // @formatter:off
        String xml = "<beans xmlns='http://www.springframework.org/schema/beans' xmlns:xsi='http://www.w3.org/2001/XMLSchema-instance' "
                        + "xsi:schemaLocation='http://www.springframework.org/schema/beans https://www.springframework.org/schema/beans/spring-beans.xsd'>"
                        + "<bean id='builder' class='datawave.core.common.zookeeper.ZkClientBuilder'>"
                        + "<property name='connectString' value='" + server.getConnectString() + "'/>"
                        + "</bean>"
                        + "<bean id='limits' class='datawave.webservice.query.limit.QueryLimitConfiguration'>"
                        + "<property name='defaultUserQueryLimit' value='" + userLimit + "'/>"
                        + "<property name='defaultSystemQueryLimit' value='" + systemLimit + "'/>"
                        + "</bean>"
                        + "<bean id='queryLimiterConfig' class='datawave.webservice.query.limit.QueryLimiterImplConfiguration'>"
                        + "<property name='mode' value='" + mode
                        + "'/><property name='zkClientBuilder' ref='builder'/>"
                        + "<property name='limitConfiguration' ref='limits'/>"
                        + "<property name='limitConfigPublisherConfiguration' ref='queryLimitConfigPublisherConfig'/>"
                        + "</bean>"
                        + "<bean id='queryLimitConfigPublisherConfig' class='datawave.core.common.zookeeper.ZkPojoPublisherConfiguration'>"
                        + "<property name='zkClientBuilder' ref='builder'/>"
                        + "<property name='namespace' value='" + publisherNamespace + "'/>"
                        + publisherProperties
                        + "</bean>"
                        + "</beans>";
        // @formatter:on
        Files.writeString(directory.resolve("limiter.xml"), xml);
    }

    private LimitProvider limitProvider() {
        return (LimitProvider) ReflectionTestUtils.getField(limiter, "limitProvider");
    }

    private CuratorFramework client() {
        return (CuratorFramework) ReflectionTestUtils.getField(limiter, "zkClient");
    }

    private QueryHeartbeatCache cache() {
        return (QueryHeartbeatCache) ReflectionTestUtils.getField(limiter, "heartbeatCache");
    }

    private ActiveQueryTracker tracker() {
        return (ActiveQueryTracker) ReflectionTestUtils.getField(limiter, "activeQueryTracker");
    }

    @SuppressWarnings("unchecked")
    private ZkPojoPublisherImpl<QueryLimitConfiguration> publisher() {
        return (ZkPojoPublisherImpl<QueryLimitConfiguration>) ReflectionTestUtils.getField(ReflectionTestUtils.getField(limiter, "limitConfigPublisherManager"),
                        "publisher");
    }

    /**
     * Return the given publisher's Zookeeper client, which is null once the publisher is shut down.
     */
    private CuratorFramework publisherClient(ZkPojoPublisherImpl<QueryLimitConfiguration> publisher) {
        return (CuratorFramework) ReflectionTestUtils.getField(publisher, "zkClient");
    }

    /**
     * Return whether the given publisher holds the Zookeeper lock on its namespace.
     */
    private boolean lockHeld(ZkPojoPublisherImpl<QueryLimitConfiguration> publisher) {
        return ((AtomicBoolean) ReflectionTestUtils.getField(publisher, "lockHeld")).get();
    }

    private CloseableListener listener() {
        return (CloseableListener) ReflectionTestUtils.getField(ReflectionTestUtils.getField(limiter, "limitConfigPublisherManager"), "listener");
    }
}
