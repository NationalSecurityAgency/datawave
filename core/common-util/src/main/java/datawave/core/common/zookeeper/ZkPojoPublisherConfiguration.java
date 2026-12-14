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
     * How long to wait for the namespace lock held by another publisher with the same server IP address to be released during setup. This should exceed the
     * Zookeeper session timeout, so that a lock left behind by a publisher that stopped without closing its Zookeeper client expires within the wait.
     */
    private long namespaceLockTimeout = 90L;

    /**
     * The time unit for {@link #namespaceLockTimeout}.
     */
    private TimeUnit namespaceLockTimeoutUnit = TimeUnit.SECONDS;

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
        this.namespaceLockTimeout = other.namespaceLockTimeout;
        this.namespaceLockTimeoutUnit = other.namespaceLockTimeoutUnit;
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

    public long getNamespaceLockTimeout() {
        return namespaceLockTimeout;
    }

    public void setNamespaceLockTimeout(long namespaceLockTimeout) {
        this.namespaceLockTimeout = namespaceLockTimeout;
    }

    public TimeUnit getNamespaceLockTimeoutUnit() {
        return namespaceLockTimeoutUnit;
    }

    public void setNamespaceLockTimeoutUnit(TimeUnit namespaceLockTimeoutUnit) {
        this.namespaceLockTimeoutUnit = namespaceLockTimeoutUnit;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        ZkPojoPublisherConfiguration that = (ZkPojoPublisherConfiguration) o;
        return zkClientConnectTimeout == that.zkClientConnectTimeout && zkCacheInitializationTimeout == that.zkCacheInitializationTimeout
                        && Objects.equals(namespace, that.namespace) && Objects.equals(zkClientBuilder, that.zkClientBuilder)
                        && Objects.equals(hdfsConfigUrls, that.hdfsConfigUrls) && zkClientConnectTimeoutUnit == that.zkClientConnectTimeoutUnit
                        && zkCacheInitializationTimeoutUnit == that.zkCacheInitializationTimeoutUnit && namespaceLockTimeout == that.namespaceLockTimeout
                        && namespaceLockTimeoutUnit == that.namespaceLockTimeoutUnit;
    }

    @Override
    public int hashCode() {
        return Objects.hash(namespace, zkClientBuilder, hdfsConfigUrls, zkClientConnectTimeout, zkClientConnectTimeoutUnit, zkCacheInitializationTimeout,
                        zkCacheInitializationTimeoutUnit, namespaceLockTimeout, namespaceLockTimeoutUnit);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", ZkPojoPublisherConfiguration.class.getSimpleName() + "[", "]").add("namespace='" + namespace + "'")
                        .add("zkClientBuilder=" + zkClientBuilder).add("hdfsConfigUrls='" + hdfsConfigUrls + "'")
                        .add("zkClientConnectTimeout=" + zkClientConnectTimeout).add("zkClientConnectTimeoutUnit=" + zkClientConnectTimeoutUnit)
                        .add("zkCacheInitializationTimeout=" + zkCacheInitializationTimeout)
                        .add("zkCacheInitializationTimeoutUnit=" + zkCacheInitializationTimeoutUnit).add("namespaceLockTimeout=" + namespaceLockTimeout)
                        .add("namespaceLockTimeoutUnit=" + namespaceLockTimeoutUnit).toString();
    }
}
