package datawave.webservice.query.limit;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import datawave.core.common.zookeeper.CloseableListener;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;
import datawave.core.common.zookeeper.ZkPojoPublisherImpl;

/**
 * Manages the lifecycle of {@link ZkPojoPublisherImpl} instances within {@link QueryLimiterImpl}, and the listeners registered with them.
 * <p>
 * This class is not thread-safe. It is intended to be used by a {@link QueryLimiterImpl}. Some methods are expected to be executed while holding one of the
 * limiter's locks, while others are expected to be executed specifically when not holding one of the limiter's locks:
 * <ul>
 * <li>{@link #isCurrent(ZkPojoPublisherConfiguration)}: must be called while holding the limiter's read or write lock.</li>
 * <li>{@link #isBlockedByCurrent(ZkPojoPublisherConfiguration)}: must be called while holding the limiter's read or write lock.</li>
 * <li>{@link #update(ZkPojoPublisherConfiguration, PreparedResource, Consumer)}: must be called while holding the limiter's write lock</li>
 * <li>{@link #retire()}: must be called while holding the limiter's write lock</li>
 * <li>{@link #prepare(ZkPojoPublisherConfiguration)}: must NOT be called while holding the write lock</li>
 * <li>{@link #shutdownRetired()}: must NOT be called while holding the write lock</li>
 * </ul>
 * Publishers are never shut down while holding the write lock; a publisher holds its own lock while supplying updates to the listener, which acquires the
 * limiter's write lock. Replaced publishers are instead retired, and must be shut down via {@link #shutdownRetired()} after the write lock is released.
 * <p>
 * A publisher holds a Zookeeper lock on its namespace for the current server until it is shut down, so a new publisher with the same namespace cannot be set up
 * while the current one is running. In that case, the current publisher must be retired and shut down before preparing the new one.
 */
class LimitConfigPublisherManager {

    private static final Logger log = LoggerFactory.getLogger(LimitConfigPublisherManager.class);

    /**
     * Creates new, unconfigured publishers. This exists only so that tests can wire in mock publishers.
     */
    private final Supplier<ZkPojoPublisherImpl<QueryLimitConfiguration>> publisherFactory;

    /**
     * The current publisher, or null if none is configured or the limiter is not active.
     */
    private ZkPojoPublisherImpl<QueryLimitConfiguration> publisher;

    /**
     * The listener registered with {@link #publisher}, or null if there is no publisher.
     */
    private CloseableListener listener;

    /**
     * Publishers that have been replaced or are no longer needed, and must be shut down by {@link #shutdownRetired()}.
     */
    private final Queue<ZkPojoPublisherImpl<QueryLimitConfiguration>> retiredPublishers = new ConcurrentLinkedQueue<>();

    LimitConfigPublisherManager() {
        this(() -> new ZkPojoPublisherImpl<>(QueryLimitConfiguration.class));
    }

    /**
     * Create a manager that creates publishers with the given factory. Package-private for testing.
     *
     * @param publisherFactory
     *            creates new, unconfigured publishers
     */
    LimitConfigPublisherManager(Supplier<ZkPojoPublisherImpl<QueryLimitConfiguration>> publisherFactory) {
        this.publisherFactory = publisherFactory;
    }

    /**
     * Return whether the current publisher was set up with the given configuration.
     *
     * @param publisherConfig
     *            the publisher configuration
     * @return true if there is a current publisher with an equal configuration, or false otherwise
     */
    boolean isCurrent(ZkPojoPublisherConfiguration publisherConfig) {
        // Compare against the publisher's own configuration, since the limiter's configuration may have been replaced since the publisher was set up.
        return this.publisher != null && Objects.equals(publisherConfig, this.publisher.getConfiguration());
    }

    /**
     * Return whether the current publisher has a different configuration but the same namespace as the given configuration, and so must be shut down before a
     * publisher with the given configuration can be set up.
     *
     * @param publisherConfig
     *            the publisher configuration, possibly null
     * @return true if the current publisher must be shut down first, or false otherwise
     */
    boolean isBlockedByCurrent(ZkPojoPublisherConfiguration publisherConfig) {
        return publisherConfig != null && !isCurrent(publisherConfig) && this.publisher != null && hasNamespace(this.publisher, publisherConfig.getNamespace());
    }

    /**
     * Set up a new publisher with the given configuration. This waits for the publisher to connect to Zookeeper and initialize its caches, and so must be
     * called without holding the limiter's write lock. This minimizes the time needed to hold the lock.
     *
     * @param publisherConfig
     *            the publisher configuration
     * @return the prepared publisher, which the caller must close after activation
     */
    PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> prepare(ZkPojoPublisherConfiguration publisherConfig) {
        return PreparedResource.of(publisherConfig, () -> create(publisherConfig), publisher -> {
            log.debug("Shutting down unused prepared limit configuration publisher");
            shutdown(publisher);
        });
    }

    /**
     * Ensure the current publisher has the given configuration and the given consumer is listening to it. If the configuration changed, the current publisher
     * is retired first, so that a failure to set up the new publisher leaves no publisher behind. If the configuration is null, no publisher is set up.
     *
     * @param publisherConfig
     *            the publisher configuration, possibly null
     * @param preparedPublisher
     *            a publisher set up before obtaining the write lock, or the error that occurred while setting it up. May be null, or prepared for a different
     *            configuration, in which case a new publisher is set up while holding the write lock.
     * @param consumer
     *            the consumer of published updates
     * @throws Exception
     *             if the new publisher could not be set up
     */
    void update(ZkPojoPublisherConfiguration publisherConfig, PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> preparedPublisher,
                    Consumer<QueryLimitConfiguration> consumer) throws Exception {
        if (isCurrent(publisherConfig)) {
            log.debug("Limit configuration publisher configuration is unchanged, skipping initialization");
            return;
        }

        retire();

        if (publisherConfig == null) {
            log.debug("No limit configuration publisher is configured, skipping initialization");
            return;
        }

        if (preparedPublisher != null && preparedPublisher.isFor(publisherConfig)) {
            // Use the publisher set up before obtaining the write lock, or throw the error that occurred while setting it up.
            this.publisher = preparedPublisher.take();
        } else {
            // A publisher was not set up for this configuration before obtaining the write lock, e.g. because another thread retired it in the meantime.
            // Fail rather than wait for a retired publisher with the same namespace to release its lock, since it cannot be shut down while holding the
            // write lock.
            if (this.retiredPublishers.stream().anyMatch(retired -> hasNamespace(retired, publisherConfig.getNamespace()))) {
                throw new IllegalStateException("Cannot set up limit configuration publisher for namespace " + publisherConfig.getNamespace()
                                + " until the retired publisher with the same namespace is shut down");
            }
            log.debug("No limit configuration publisher was prepared, setting up while holding the write lock");
            this.publisher = create(publisherConfig);
        }

        log.debug("Creating listener for query limit configuration updates");
        this.listener = this.publisher.createListener(consumer);
    }

    /**
     * Close the listener, and queue the current publisher to be shut down by {@link #shutdownRetired()}.
     */
    void retire() {
        if (this.listener != null) {
            log.debug("Closing limit update listener");
            try {
                this.listener.close();
            } catch (Exception e) {
                log.warn("Error when closing limit config update listener", e);
            }
            this.listener = null;
        }
        if (this.publisher != null) {
            log.debug("Retiring limit configuration publisher");
            this.retiredPublishers.add(this.publisher);
            this.publisher = null;
        }
    }

    /**
     * Shut down any retired publishers. Must not be called while holding the limiter's write lock.
     */
    void shutdownRetired() {
        ZkPojoPublisherImpl<QueryLimitConfiguration> retired;
        while ((retired = this.retiredPublishers.poll()) != null) {
            log.debug("Shutting down retired limit configuration publisher");
            shutdown(retired);
        }
    }

    /**
     * Create and set up a new publisher. This waits for the publisher to connect to Zookeeper and initialize its caches.
     */
    private ZkPojoPublisherImpl<QueryLimitConfiguration> create(ZkPojoPublisherConfiguration publisherConfig) {
        log.debug("Setting up limit configuration publisher with configuration {}", publisherConfig);
        ZkPojoPublisherImpl<QueryLimitConfiguration> newPublisher = publisherFactory.get();
        newPublisher.setConfiguration(publisherConfig);
        // The publisher shuts itself down if setup fails.
        newPublisher.setup();
        return newPublisher;
    }

    private static boolean hasNamespace(ZkPojoPublisherImpl<QueryLimitConfiguration> publisher, String namespace) {
        ZkPojoPublisherConfiguration publisherConfig = publisher.getConfiguration();
        return publisherConfig != null && Objects.equals(publisherConfig.getNamespace(), namespace);
    }

    private void shutdown(ZkPojoPublisherImpl<QueryLimitConfiguration> publisher) {
        try {
            publisher.shutdown();
        } catch (Exception e) {
            log.error("Error shutting down limit configuration publisher", e);
        }
    }
}
