package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.core.common.zookeeper.CloseableListener;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;
import datawave.core.common.zookeeper.ZkPojoPublisherImpl;

class LimitConfigPublisherManagerTest {

    private final Consumer<QueryLimitConfiguration> consumer = config -> {};

    /**
     * The publishers created by the manager's publisher factory, in order of creation.
     */
    private final List<ZkPojoPublisherImpl<QueryLimitConfiguration>> createdPublishers = new ArrayList<>();

    /**
     * If set, the next publisher created will throw this from setup().
     */
    private RuntimeException nextSetupError;

    private LimitConfigPublisherManager manager;

    @BeforeEach
    void setUp() {
        manager = new LimitConfigPublisherManager(this::newMockPublisher);
    }

    @DisplayName("Method isCurrent()")
    @Nested
    class IsCurrentTests {

        @DisplayName("returns false when there is no publisher")
        @Test
        void noPublisher() {
            assertThat(manager.isCurrent(config("a"))).isFalse();
            assertThat(manager.isCurrent(null)).isFalse();
        }

        @DisplayName("returns true only for a configuration equal to the current publisher's")
        @Test
        void withPublisher() throws Exception {
            manager.update(config("a"), null, consumer);

            assertThat(manager.isCurrent(config("a"))).isTrue();
            assertThat(manager.isCurrent(config("b"))).isFalse();
            assertThat(manager.isCurrent(null)).isFalse();
        }
    }

    @DisplayName("Method isBlockedByCurrent()")
    @Nested
    class IsBlockedByCurrentTests {

        @DisplayName("returns false when there is no publisher")
        @Test
        void noPublisher() {
            assertThat(manager.isBlockedByCurrent(config("a"))).isFalse();
        }

        @DisplayName("returns false when the configuration is null")
        @Test
        void nullConfig() throws Exception {
            manager.update(config("a"), null, consumer);

            assertThat(manager.isBlockedByCurrent(null)).isFalse();
        }

        @DisplayName("returns false when the configuration is equal to the current publisher's")
        @Test
        void sameConfig() throws Exception {
            manager.update(config("a"), null, consumer);

            assertThat(manager.isBlockedByCurrent(config("a"))).isFalse();
        }

        @DisplayName("returns false when the configuration has a different namespace")
        @Test
        void differentNamespace() throws Exception {
            manager.update(config("a"), null, consumer);

            assertThat(manager.isBlockedByCurrent(config("b"))).isFalse();
        }

        @DisplayName("returns true when the configuration is different but has the same namespace")
        @Test
        void differentConfigSameNamespace() throws Exception {
            manager.update(config("a"), null, consumer);

            ZkPojoPublisherConfiguration changed = config("a");
            changed.setHdfsConfigUrls("file:///other");
            assertThat(manager.isBlockedByCurrent(changed)).isTrue();
        }
    }

    @DisplayName("Method update()")
    @Nested
    class UpdateTests {

        @DisplayName("does nothing when the configuration is null and there is no publisher")
        @Test
        void nullConfigWithoutPublisher() throws Exception {
            manager.update(null, null, consumer);

            assertThat(createdPublishers).isEmpty();
            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
        }

        @DisplayName("sets up a new publisher and registers the consumer with it when none was prepared")
        @Test
        void createsPublisher() throws Exception {
            ZkPojoPublisherConfiguration config = config("a");

            manager.update(config, null, consumer);

            assertThat(createdPublishers).hasSize(1);
            ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = createdPublishers.get(0);
            verify(publisher).setConfiguration(config);
            verify(publisher).setup();
            verify(publisher).createListener(consumer);
            assertThat(publisher()).isSameAs(publisher);
            assertThat(listener()).isNotNull();
        }

        @DisplayName("uses a publisher prepared for the same configuration, which is not released when the prepared resource is closed")
        @Test
        void usesPreparedPublisher() throws Exception {
            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepared = manager.prepare(config("a"));
            ZkPojoPublisherImpl<QueryLimitConfiguration> preparedPublisher = createdPublishers.get(0);

            manager.update(config("a"), prepared, consumer);
            prepared.close();

            assertThat(createdPublishers).containsExactly(preparedPublisher);
            assertThat(publisher()).isSameAs(preparedPublisher);
            verify(preparedPublisher).createListener(consumer);
            verify(preparedPublisher, never()).shutdown();
        }

        @DisplayName("ignores a publisher prepared for a different configuration, which is released when the prepared resource is closed")
        @Test
        void ignoresPublisherPreparedForOtherConfig() throws Exception {
            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepared = manager.prepare(config("other"));
            ZkPojoPublisherImpl<QueryLimitConfiguration> preparedPublisher = createdPublishers.get(0);

            manager.update(config("a"), prepared, consumer);
            prepared.close();

            assertThat(createdPublishers).hasSize(2);
            assertThat(publisher()).isSameAs(createdPublishers.get(1));
            verify(preparedPublisher, never()).createListener(any());
            verify(preparedPublisher).shutdown();
        }

        @DisplayName("throws the error that occurred while preparing the publisher, leaving no publisher")
        @Test
        void throwsPreparedError() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherImpl<QueryLimitConfiguration> original = publisher();
            CloseableListener originalListener = listener();

            RuntimeException setupError = new RuntimeException("cannot set up publisher");
            nextSetupError = setupError;
            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepared = manager.prepare(config("b"));

            assertThatThrownBy(() -> manager.update(config("b"), prepared, consumer)).isSameAs(setupError);

            // The original publisher was retired before the error was thrown.
            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
            verify(originalListener).close();
            manager.shutdownRetired();
            verify(original).shutdown();
        }

        @DisplayName("throws the error that occurred while setting up a publisher that was not prepared, leaving no publisher")
        @Test
        void throwsSetupError() {
            RuntimeException setupError = new RuntimeException("cannot set up publisher");
            nextSetupError = setupError;

            assertThatThrownBy(() -> manager.update(config("a"), null, consumer)).isSameAs(setupError);

            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
        }

        @DisplayName("keeps the current publisher and listener when the configuration is unchanged")
        @Test
        void unchangedConfig() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = publisher();
            CloseableListener listener = listener();

            manager.update(config("a"), null, consumer);

            assertThat(createdPublishers).containsExactly(publisher);
            assertThat(publisher()).isSameAs(publisher);
            assertThat(listener()).isSameAs(listener);
            verify(publisher, times(1)).createListener(any());
            verify(listener, never()).close();
        }

        @DisplayName("retires the current publisher, without shutting it down, when the configuration changes")
        @Test
        void changedConfig() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherImpl<QueryLimitConfiguration> original = publisher();
            CloseableListener originalListener = listener();

            manager.update(config("b"), null, consumer);

            assertThat(publisher()).isNotNull().isNotSameAs(original);
            assertThat(listener()).isNotNull().isNotSameAs(originalListener);
            verify(originalListener).close();
            verify(original, never()).shutdown();

            manager.shutdownRetired();
            verify(original).shutdown();
            verify(publisher(), never()).shutdown();
        }

        @DisplayName("throws without setting up a publisher when none was prepared and a retired publisher has the same namespace")
        @Test
        void retiredPublisherWithSameNamespace() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherConfiguration changed = config("a");
            changed.setHdfsConfigUrls("file:///other");

            assertThatThrownBy(() -> manager.update(changed, null, consumer)).isInstanceOf(IllegalStateException.class).hasMessage(
                            "Cannot set up limit configuration publisher for namespace a until the retired publisher with the same namespace is shut down");

            assertThat(createdPublishers).hasSize(1);
            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
        }

        @DisplayName("sets up a publisher that was not prepared once the retired publisher with the same namespace is shut down")
        @Test
        void retiredPublisherWithSameNamespaceShutDown() throws Exception {
            manager.update(config("a"), null, consumer);
            manager.retire();
            manager.shutdownRetired();
            ZkPojoPublisherConfiguration changed = config("a");
            changed.setHdfsConfigUrls("file:///other");

            manager.update(changed, null, consumer);

            assertThat(createdPublishers).hasSize(2);
            assertThat(publisher()).isSameAs(createdPublishers.get(1));
        }

        @DisplayName("retires the current publisher when the configuration becomes null")
        @Test
        void configBecomesNull() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherImpl<QueryLimitConfiguration> original = publisher();
            CloseableListener originalListener = listener();

            manager.update(null, null, consumer);

            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
            verify(originalListener).close();
            manager.shutdownRetired();
            verify(original).shutdown();
        }
    }

    @DisplayName("Method retire()")
    @Nested
    class RetireTests {

        @DisplayName("does nothing when there is no publisher")
        @Test
        void noPublisher() {
            assertThatCode(manager::retire).doesNotThrowAnyException();
            assertThatCode(manager::shutdownRetired).doesNotThrowAnyException();
        }

        @DisplayName("closes the listener and queues the publisher to be shut down by shutdownRetired()")
        @Test
        void retiresPublisher() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = publisher();
            CloseableListener listener = listener();

            manager.retire();

            verify(listener).close();
            verify(publisher, never()).shutdown();
            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
            assertThat(manager.isCurrent(config("a"))).isFalse();

            manager.shutdownRetired();
            verify(publisher).shutdown();
        }

        @DisplayName("still retires the publisher when closing the listener throws an exception")
        @Test
        void listenerCloseFails() throws Exception {
            manager.update(config("a"), null, consumer);
            ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = publisher();
            doThrow(new IllegalStateException("cannot close")).when(listener()).close();

            assertThatCode(manager::retire).doesNotThrowAnyException();

            assertThat(publisher()).isNull();
            assertThat(listener()).isNull();
            manager.shutdownRetired();
            verify(publisher).shutdown();
        }
    }

    @DisplayName("Method shutdownRetired()")
    @Nested
    class ShutdownRetiredTests {

        @DisplayName("shuts down each retired publisher exactly once")
        @Test
        void shutsDownEachOnce() throws Exception {
            manager.update(config("a"), null, consumer);
            manager.update(config("b"), null, consumer);
            manager.retire();

            manager.shutdownRetired();
            manager.shutdownRetired();

            assertThat(createdPublishers).hasSize(2);
            for (ZkPojoPublisherImpl<QueryLimitConfiguration> publisher : createdPublishers) {
                verify(publisher, times(1)).shutdown();
            }
        }

        @DisplayName("continues shutting down retired publishers when one throws an exception")
        @Test
        void continuesAfterFailure() throws Exception {
            manager.update(config("a"), null, consumer);
            manager.update(config("b"), null, consumer);
            manager.retire();
            doThrow(new IllegalStateException("cannot shut down")).when(createdPublishers.get(0)).shutdown();

            assertThatCode(manager::shutdownRetired).doesNotThrowAnyException();

            verify(createdPublishers.get(1)).shutdown();
        }
    }

    @DisplayName("Method prepare()")
    @Nested
    class PrepareTests {

        @DisplayName("sets up a new publisher with the given configuration")
        @Test
        void setsUpPublisher() throws Exception {
            ZkPojoPublisherConfiguration config = config("a");

            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepared = manager.prepare(config);

            ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = createdPublishers.get(0);
            verify(publisher).setConfiguration(config);
            verify(publisher).setup();
            assertThat(prepared.isFor(config("a"))).isTrue();
            assertThat(prepared.take()).isSameAs(publisher);
            // Preparing a publisher does not make it current.
            assertThat(manager.isCurrent(config)).isFalse();
        }

        @DisplayName("shuts down the publisher when the unused prepared resource is closed")
        @Test
        void shutsDownUnusedPublisher() {
            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepared = manager.prepare(config("a"));

            prepared.close();

            verify(createdPublishers.get(0)).shutdown();
        }

        @DisplayName("captures an error that occurs while setting up the publisher")
        @Test
        void capturesSetupError() {
            RuntimeException setupError = new RuntimeException("cannot set up publisher");
            nextSetupError = setupError;

            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepared = manager.prepare(config("a"));

            assertThatThrownBy(prepared::take).isSameAs(setupError);
        }
    }

    private static ZkPojoPublisherConfiguration config(String namespace) {
        ZkPojoPublisherConfiguration config = new ZkPojoPublisherConfiguration();
        config.setNamespace(namespace);
        return config;
    }

    /**
     * Create a mock publisher that, like the real publisher, returns the configuration supplied to it, and creates a new mock listener for each consumer.
     */
    @SuppressWarnings("unchecked")
    private ZkPojoPublisherImpl<QueryLimitConfiguration> newMockPublisher() {
        ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = mock(ZkPojoPublisherImpl.class);
        AtomicReference<ZkPojoPublisherConfiguration> publisherConfig = new AtomicReference<>();
        doAnswer(invocation -> {
            publisherConfig.set(invocation.getArgument(0));
            return null;
        }).when(publisher).setConfiguration(any());
        when(publisher.getConfiguration()).thenAnswer(invocation -> publisherConfig.get());
        when(publisher.createListener(any())).thenAnswer(invocation -> mock(CloseableListener.class));
        if (nextSetupError != null) {
            doThrow(nextSetupError).when(publisher).setup();
            nextSetupError = null;
        }
        createdPublishers.add(publisher);
        return publisher;
    }

    @SuppressWarnings("unchecked")
    private ZkPojoPublisherImpl<QueryLimitConfiguration> publisher() {
        return (ZkPojoPublisherImpl<QueryLimitConfiguration>) ReflectionTestUtils.getField(manager, "publisher");
    }

    private CloseableListener listener() {
        return (CloseableListener) ReflectionTestUtils.getField(manager, "listener");
    }
}
