package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import datawave.core.common.zookeeper.ZkClientBuilder;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;

class QueryLimiterImplConfigurationTest {

    /**
     * Verify that the copy constructor copies every field, so that the copy is equal to the original.
     */
    @Test
    void copyConstructorCopiesAllFields() {
        QueryLimiterImplConfiguration original = createConfig();

        QueryLimiterImplConfiguration copy = new QueryLimiterImplConfiguration(original);

        assertThat(copy).isNotSameAs(original).isEqualTo(original).hasSameHashCodeAs(original);
        assertThat(copy.getQueryLogicCacheTimeout()).isEqualTo(1);
        assertThat(copy.getQueryLogicCacheTimeoutUnit()).isEqualTo(TimeUnit.MINUTES);
        assertThat(copy.getQueryCountsCacheTimeout()).isEqualTo(2);
        assertThat(copy.getQueryCountsCacheTimeoutUnit()).isEqualTo(TimeUnit.HOURS);
        assertThat(copy.toString()).isEqualTo(original.toString());
    }

    /**
     * Verify that separately created configurations with the same values are equal.
     */
    @Test
    void equalValuesAreEqual() {
        assertThat(createConfig()).isEqualTo(createConfig()).hasSameHashCodeAs(createConfig());
    }

    /**
     * Verify that configurations differing in any field are not equal.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("modifications")
    void differingValuesAreNotEqual(String field, Consumer<QueryLimiterImplConfiguration> modification) {
        QueryLimiterImplConfiguration modified = createConfig();
        modification.accept(modified);

        assertThat(modified).isNotEqualTo(createConfig());
    }

    static Stream<Arguments> modifications() {
        // @formatter:off
        return Stream.of(
                        Arguments.of("mode", (Consumer<QueryLimiterImplConfiguration>) c -> c.setMode(QueryLimiterMode.TRACK_ONLY)),
                        Arguments.of("zkClientBuilder", (Consumer<QueryLimiterImplConfiguration>) c -> c.setZkClientBuilder(new ZkClientBuilder().setConnectString("other:2181"))),
                        Arguments.of("limitConfiguration", (Consumer<QueryLimiterImplConfiguration>) c -> c.getLimitConfiguration().setDefaultUserQueryLimit(99)),
                        Arguments.of("limitConfigPublisherConfiguration", (Consumer<QueryLimiterImplConfiguration>) c -> c.getLimitConfigPublisherConfiguration().setNamespace("other")),
                        Arguments.of("heartbeatCleanupInterval", (Consumer<QueryLimiterImplConfiguration>) c -> c.setHeartbeatCleanupInterval(99)),
                        Arguments.of("heartbeatCleanupIntervalUnit", (Consumer<QueryLimiterImplConfiguration>) c -> c.setHeartbeatCleanupIntervalUnit(TimeUnit.DAYS)),
                        Arguments.of("zkClientConnectTimeout", (Consumer<QueryLimiterImplConfiguration>) c -> c.setZkClientConnectTimeout(99)),
                        Arguments.of("zkClientConnectTimeoutUnit", (Consumer<QueryLimiterImplConfiguration>) c -> c.setZkClientConnectTimeoutUnit(TimeUnit.DAYS)),
                        Arguments.of("nodeCreationTimeout", (Consumer<QueryLimiterImplConfiguration>) c -> c.setNodeCreationTimeout(99)),
                        Arguments.of("nodeCreationTimeoutUnit", (Consumer<QueryLimiterImplConfiguration>) c -> c.setNodeCreationTimeoutUnit(TimeUnit.DAYS)),
                        Arguments.of("queryLogicCacheTimeout", (Consumer<QueryLimiterImplConfiguration>) c -> c.setQueryLogicCacheTimeout(99)),
                        Arguments.of("queryLogicCacheTimeoutUnit", (Consumer<QueryLimiterImplConfiguration>) c -> c.setQueryLogicCacheTimeoutUnit(TimeUnit.DAYS)),
                        Arguments.of("queryCountsCacheTimeout", (Consumer<QueryLimiterImplConfiguration>) c -> c.setQueryCountsCacheTimeout(99)),
                        Arguments.of("queryCountsCacheTimeoutUnit", (Consumer<QueryLimiterImplConfiguration>) c -> c.setQueryCountsCacheTimeoutUnit(TimeUnit.DAYS)));
        // @formatter:on
    }

    /**
     * Create a configuration where every field is set to a value distinct from its default and from every other field.
     */
    private static QueryLimiterImplConfiguration createConfig() {
        QueryLimitConfiguration limitConfig = new QueryLimitConfiguration();
        limitConfig.setDefaultUserQueryLimit(5);

        ZkPojoPublisherConfiguration publisherConfig = new ZkPojoPublisherConfiguration();
        publisherConfig.setNamespace("namespace");

        QueryLimiterImplConfiguration config = new QueryLimiterImplConfiguration();
        config.setMode(QueryLimiterMode.ENFORCE);
        config.setZkClientBuilder(new ZkClientBuilder().setConnectString("localhost:2181"));
        // Use a deep copy, since deep copies normalize null lists to empty lists, as the copy constructor's deep copy will.
        config.setLimitConfiguration(limitConfig.deepCopy());
        config.setLimitConfigPublisherConfiguration(publisherConfig);
        config.setHeartbeatCleanupInterval(3);
        config.setHeartbeatCleanupIntervalUnit(TimeUnit.MILLISECONDS);
        config.setZkClientConnectTimeout(4);
        config.setZkClientConnectTimeoutUnit(TimeUnit.MICROSECONDS);
        config.setNodeCreationTimeout(5);
        config.setNodeCreationTimeoutUnit(TimeUnit.NANOSECONDS);
        config.setQueryLogicCacheTimeout(1);
        config.setQueryLogicCacheTimeoutUnit(TimeUnit.MINUTES);
        config.setQueryCountsCacheTimeout(2);
        config.setQueryCountsCacheTimeoutUnit(TimeUnit.HOURS);
        return config;
    }
}
