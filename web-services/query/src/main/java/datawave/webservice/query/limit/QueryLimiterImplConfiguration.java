package datawave.webservice.query.limit;

import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;

import datawave.core.common.zookeeper.ZkClientBuilder;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;

/**
 * Represents a configuration for a {@link QueryLimiterImpl}.
 */
public class QueryLimiterImplConfiguration {

    /**
     * The mode that the limiter will start up in.
     */
    private QueryLimiterMode mode = QueryLimiterMode.DISABLED;

    /**
     * The configuration for creating the Zookeeper client.
     */
    private ZkClientBuilder zkClientBuilder;

    /**
     * The limits to enforce.
     */
    private QueryLimitConfiguration limitConfiguration;

    /**
     * The configuration for the publisher of {@link QueryLimitConfiguration} updates. If null, no publisher is created, and the limits can only be updated via
     * a Spring CDI refresh.
     */
    private ZkPojoPublisherConfiguration limitConfigPublisherConfiguration;

    /**
     * The interval at which the heartbeat cache will periodically be cleaned up of stopped heartbeats.
     */
    private long heartbeatCleanupInterval = 10;

    /**
     * The time unit for {@link #heartbeatCleanupInterval}.
     */
    private TimeUnit heartbeatCleanupIntervalUnit = TimeUnit.MINUTES;

    /**
     * The timeout for establishing a connection to Zookeeper.
     */
    private int zkClientConnectTimeout = 30;

    /**
     * The time unit for {@link #zkClientConnectTimeout}.
     */
    private TimeUnit zkClientConnectTimeoutUnit = TimeUnit.SECONDS;

    /**
     * The timeout for the creation of new ephemeral nodes.
     */
    private int nodeCreationTimeout = 1;

    /**
     * The time unit for {@link #nodeCreationTimeout}.
     */
    private TimeUnit nodeCreationTimeoutUnit = TimeUnit.SECONDS;

    /**
     * The timeout for the query logic cache to reach a healthy state during setup.
     */
    private long queryLogicCacheTimeout = 30;

    /**
     * The time unit for {@link #queryLogicCacheTimeout}.
     */
    private TimeUnit queryLogicCacheTimeoutUnit = TimeUnit.SECONDS;

    /**
     * The timeout for the query counts cache to reach a healthy state during setup.
     */
    private long queryCountsCacheTimeout = 30;

    /**
     * The time unit for {@link #queryCountsCacheTimeout}.
     */
    private TimeUnit queryCountsCacheTimeoutUnit = TimeUnit.SECONDS;

    /**
     * Default constructor.
     */
    public QueryLimiterImplConfiguration() {}

    /**
     * Return a deep copy of the given configuration.
     *
     * @param other
     *            the instance to copy
     */
    public QueryLimiterImplConfiguration(QueryLimiterImplConfiguration other) {
        this.mode = other.mode;
        this.zkClientBuilder = other.zkClientBuilder == null ? null : other.zkClientBuilder.duplicate();
        this.limitConfiguration = other.limitConfiguration == null ? null : other.limitConfiguration.deepCopy();
        this.limitConfigPublisherConfiguration = other.limitConfigPublisherConfiguration == null ? null
                        : new ZkPojoPublisherConfiguration(other.limitConfigPublisherConfiguration);
        this.heartbeatCleanupInterval = other.heartbeatCleanupInterval;
        this.heartbeatCleanupIntervalUnit = other.heartbeatCleanupIntervalUnit;
        this.zkClientConnectTimeout = other.zkClientConnectTimeout;
        this.zkClientConnectTimeoutUnit = other.zkClientConnectTimeoutUnit;
        this.nodeCreationTimeout = other.nodeCreationTimeout;
        this.nodeCreationTimeoutUnit = other.nodeCreationTimeoutUnit;
        this.queryLogicCacheTimeout = other.queryLogicCacheTimeout;
        this.queryLogicCacheTimeoutUnit = other.queryLogicCacheTimeoutUnit;
        this.queryCountsCacheTimeout = other.queryCountsCacheTimeout;
        this.queryCountsCacheTimeoutUnit = other.queryCountsCacheTimeoutUnit;
    }

    public QueryLimiterMode getMode() {
        return mode;
    }

    public void setMode(QueryLimiterMode mode) {
        this.mode = mode;
    }

    public ZkClientBuilder getZkClientBuilder() {
        return zkClientBuilder;
    }

    public void setZkClientBuilder(ZkClientBuilder zkClientBuilder) {
        this.zkClientBuilder = zkClientBuilder;
    }

    public QueryLimitConfiguration getLimitConfiguration() {
        return limitConfiguration;
    }

    public void setLimitConfiguration(QueryLimitConfiguration limitConfiguration) {
        this.limitConfiguration = limitConfiguration;
    }

    public ZkPojoPublisherConfiguration getLimitConfigPublisherConfiguration() {
        return limitConfigPublisherConfiguration;
    }

    public void setLimitConfigPublisherConfiguration(ZkPojoPublisherConfiguration limitConfigPublisherConfiguration) {
        this.limitConfigPublisherConfiguration = limitConfigPublisherConfiguration;
    }

    public long getHeartbeatCleanupInterval() {
        return heartbeatCleanupInterval;
    }

    public void setHeartbeatCleanupInterval(long heartbeatCleanupInterval) {
        this.heartbeatCleanupInterval = heartbeatCleanupInterval;
    }

    public TimeUnit getHeartbeatCleanupIntervalUnit() {
        return heartbeatCleanupIntervalUnit;
    }

    public void setHeartbeatCleanupIntervalUnit(TimeUnit heartbeatCleanupIntervalUnit) {
        this.heartbeatCleanupIntervalUnit = heartbeatCleanupIntervalUnit;
    }

    public int getZkClientConnectTimeout() {
        return zkClientConnectTimeout;
    }

    public void setZkClientConnectTimeout(int zkClientConnectTimeout) {
        this.zkClientConnectTimeout = zkClientConnectTimeout;
    }

    public TimeUnit getZkClientConnectTimeoutUnit() {
        return zkClientConnectTimeoutUnit;
    }

    public void setZkClientConnectTimeoutUnit(TimeUnit zkClientConnectTimeoutUnit) {
        this.zkClientConnectTimeoutUnit = zkClientConnectTimeoutUnit;
    }

    public int getNodeCreationTimeout() {
        return nodeCreationTimeout;
    }

    public void setNodeCreationTimeout(int nodeCreationTimeout) {
        this.nodeCreationTimeout = nodeCreationTimeout;
    }

    public TimeUnit getNodeCreationTimeoutUnit() {
        return nodeCreationTimeoutUnit;
    }

    public void setNodeCreationTimeoutUnit(TimeUnit nodeCreationTimeoutUnit) {
        this.nodeCreationTimeoutUnit = nodeCreationTimeoutUnit;
    }

    public long getQueryLogicCacheTimeout() {
        return queryLogicCacheTimeout;
    }

    public void setQueryLogicCacheTimeout(long queryLogicCacheTimeout) {
        this.queryLogicCacheTimeout = queryLogicCacheTimeout;
    }

    public TimeUnit getQueryLogicCacheTimeoutUnit() {
        return queryLogicCacheTimeoutUnit;
    }

    public void setQueryLogicCacheTimeoutUnit(TimeUnit queryLogicCacheTimeoutUnit) {
        this.queryLogicCacheTimeoutUnit = queryLogicCacheTimeoutUnit;
    }

    public long getQueryCountsCacheTimeout() {
        return queryCountsCacheTimeout;
    }

    public void setQueryCountsCacheTimeout(long queryCountsCacheTimeout) {
        this.queryCountsCacheTimeout = queryCountsCacheTimeout;
    }

    public TimeUnit getQueryCountsCacheTimeoutUnit() {
        return queryCountsCacheTimeoutUnit;
    }

    public void setQueryCountsCacheTimeoutUnit(TimeUnit queryCountsCacheTimeoutUnit) {
        this.queryCountsCacheTimeoutUnit = queryCountsCacheTimeoutUnit;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        QueryLimiterImplConfiguration that = (QueryLimiterImplConfiguration) o;
        return heartbeatCleanupInterval == that.heartbeatCleanupInterval && zkClientConnectTimeout == that.zkClientConnectTimeout
                        && nodeCreationTimeout == that.nodeCreationTimeout && queryLogicCacheTimeout == that.queryLogicCacheTimeout
                        && queryCountsCacheTimeout == that.queryCountsCacheTimeout && mode == that.mode && Objects.equals(zkClientBuilder, that.zkClientBuilder)
                        && Objects.equals(limitConfiguration, that.limitConfiguration)
                        && Objects.equals(limitConfigPublisherConfiguration, that.limitConfigPublisherConfiguration)
                        && heartbeatCleanupIntervalUnit == that.heartbeatCleanupIntervalUnit && zkClientConnectTimeoutUnit == that.zkClientConnectTimeoutUnit
                        && nodeCreationTimeoutUnit == that.nodeCreationTimeoutUnit && queryLogicCacheTimeoutUnit == that.queryLogicCacheTimeoutUnit
                        && queryCountsCacheTimeoutUnit == that.queryCountsCacheTimeoutUnit;
    }

    @Override
    public int hashCode() {
        return Objects.hash(mode, zkClientBuilder, limitConfiguration, limitConfigPublisherConfiguration, heartbeatCleanupInterval,
                        heartbeatCleanupIntervalUnit, zkClientConnectTimeout, zkClientConnectTimeoutUnit, nodeCreationTimeout, nodeCreationTimeoutUnit,
                        queryLogicCacheTimeout, queryLogicCacheTimeoutUnit, queryCountsCacheTimeout, queryCountsCacheTimeoutUnit);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", QueryLimiterImplConfiguration.class.getSimpleName() + "[", "]").add("mode=" + mode)
                        .add("zkClientBuilder=" + zkClientBuilder).add("limitConfiguration=" + limitConfiguration)
                        .add("limitConfigPublisherConfiguration=" + limitConfigPublisherConfiguration)
                        .add("heartbeatCleanupInterval=" + heartbeatCleanupInterval).add("heartbeatCleanupIntervalUnit=" + heartbeatCleanupIntervalUnit)
                        .add("zkClientConnectTimeout=" + zkClientConnectTimeout).add("zkClientConnectTimeoutUnit=" + zkClientConnectTimeoutUnit)
                        .add("nodeCreationTimeout=" + nodeCreationTimeout).add("nodeCreationTimeoutUnit=" + nodeCreationTimeoutUnit)
                        .add("queryLogicCacheTimeout=" + queryLogicCacheTimeout).add("queryLogicCacheTimeoutUnit=" + queryLogicCacheTimeoutUnit)
                        .add("queryCountsCacheTimeout=" + queryCountsCacheTimeout).add("queryCountsCacheTimeoutUnit=" + queryCountsCacheTimeoutUnit).toString();
    }
}
