package datawave.core.common.zookeeper;

import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.TimeUnit;

public class ZkPojoPublisherConfiguration {

    /**
     * The Zookeeper namespace that the ZK pojo publisher will operate in. This will override the namespace of the configured {@link #zkClientBuilder}.
     */
    private String namespace;

    /**
     * The configuration for creating the Zookeeper client.
     */
    private ZkClientBuilder zkClientBuilder;

    /**
     * The URLs for loading Hadoop configuration files.
     */
    private String hdfsConfigUrls;

    /**
     * The timeout for establishing a connection to Zookeeper.
     */
    private int zkClientConnectTimeout = 30;

    /**
     * The time unit for {@link #zkClientConnectTimeout}.
     */
    private TimeUnit zkClientConnectTimeoutUnit = TimeUnit.SECONDS;

    /**
     * The timeout for initializing the Zookeeper caches.
     */
    private long zkCacheInitializationTimeout = 30L;

    /**
     * The time unit for {@link #zkCacheInitializationTimeout}.
     */
    private TimeUnit zkCacheInitializationTimeoutUnit = TimeUnit.SECONDS;

    /**
     * The interval at which the internal list set will be periodically be cleaned up of closed listeners.
     */
    private long listenerCleanupInterval = 10L;

    /**
     * The time unit for {@link #listenerCleanupInterval}.
     */
    private TimeUnit listenerCleanupIntervalUnit = TimeUnit.MINUTES;

    /**
     * Default constructor.
     */
    public ZkPojoPublisherConfiguration() {}

    /**
     * Return a deep copy of the given configuration.
     *
     * @param other
     *            the instance to copy
     */
    public ZkPojoPublisherConfiguration(ZkPojoPublisherConfiguration other) {
        this.namespace = other.namespace;
        this.zkClientBuilder = other.zkClientBuilder == null ? null : other.zkClientBuilder.duplicate();
        this.hdfsConfigUrls = other.hdfsConfigUrls;
        this.zkClientConnectTimeout = other.zkClientConnectTimeout;
        this.zkClientConnectTimeoutUnit = other.zkClientConnectTimeoutUnit;
        this.zkCacheInitializationTimeout = other.zkCacheInitializationTimeout;
        this.zkCacheInitializationTimeoutUnit = other.zkCacheInitializationTimeoutUnit;
        this.listenerCleanupInterval = other.listenerCleanupInterval;
        this.listenerCleanupIntervalUnit = other.listenerCleanupIntervalUnit;
    }

    public String getNamespace() {
        return namespace;
    }

    public void setNamespace(String namespace) {
        this.namespace = namespace;
    }

    public ZkClientBuilder getZkClientBuilder() {
        return zkClientBuilder;
    }

    public void setZkClientBuilder(ZkClientBuilder zkClientBuilder) {
        this.zkClientBuilder = zkClientBuilder;
    }

    public String getHdfsConfigUrls() {
        return hdfsConfigUrls;
    }

    public void setHdfsConfigUrls(String hdfsConfigUrls) {
        this.hdfsConfigUrls = hdfsConfigUrls;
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

    public long getZkCacheInitializationTimeout() {
        return zkCacheInitializationTimeout;
    }

    public void setZkCacheInitializationTimeout(long zkCacheInitializationTimeout) {
        this.zkCacheInitializationTimeout = zkCacheInitializationTimeout;
    }

    public TimeUnit getZkCacheInitializationTimeoutUnit() {
        return zkCacheInitializationTimeoutUnit;
    }

    public void setZkCacheInitializationTimeoutUnit(TimeUnit zkCacheInitializationTimeoutUnit) {
        this.zkCacheInitializationTimeoutUnit = zkCacheInitializationTimeoutUnit;
    }

    public long getListenerCleanupInterval() {
        return listenerCleanupInterval;
    }

    public void setListenerCleanupInterval(long listenerCleanupInterval) {
        this.listenerCleanupInterval = listenerCleanupInterval;
    }

    public TimeUnit getListenerCleanupIntervalUnit() {
        return listenerCleanupIntervalUnit;
    }

    public void setListenerCleanupIntervalUnit(TimeUnit listenerCleanupIntervalUnit) {
        this.listenerCleanupIntervalUnit = listenerCleanupIntervalUnit;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ZkPojoPublisherConfiguration that = (ZkPojoPublisherConfiguration) o;
        return zkClientConnectTimeout == that.zkClientConnectTimeout && zkCacheInitializationTimeout == that.zkCacheInitializationTimeout
                        && listenerCleanupInterval == that.listenerCleanupInterval && Objects.equals(namespace, that.namespace)
                        && Objects.equals(zkClientBuilder, that.zkClientBuilder) && Objects.equals(hdfsConfigUrls, that.hdfsConfigUrls)
                        && zkClientConnectTimeoutUnit == that.zkClientConnectTimeoutUnit
                        && zkCacheInitializationTimeoutUnit == that.zkCacheInitializationTimeoutUnit
                        && listenerCleanupIntervalUnit == that.listenerCleanupIntervalUnit;
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, zkClientBuilder, hdfsConfigUrls, zkClientConnectTimeout, zkClientConnectTimeoutUnit, zkCacheInitializationTimeout,
                        zkCacheInitializationTimeoutUnit, listenerCleanupInterval, listenerCleanupIntervalUnit);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", ZkPojoPublisherConfiguration.class.getSimpleName() + "[", "]").add("namespace='" + namespace + "'")
                        .add("zkClientBuilder=" + zkClientBuilder).add("hdfsConfigUrls='" + hdfsConfigUrls + "'")
                        .add("zkClientConnectTimeout=" + zkClientConnectTimeout).add("zkClientConnectTimeoutUnit=" + zkClientConnectTimeoutUnit)
                        .add("zkCacheInitializationTimeout=" + zkCacheInitializationTimeout)
                        .add("zkCacheInitializationTimeoutUnit=" + zkCacheInitializationTimeoutUnit).add("listenerCleanupInterval=" + listenerCleanupInterval)
                        .add("listenerCleanupIntervalUnit=" + listenerCleanupIntervalUnit).toString();
    }
}
