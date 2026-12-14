package datawave.webservice.query.limit;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeQueryId;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeQueryLogic;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeSystem;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeUserDn;

import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.security.DeclareRoles;
import javax.annotation.security.RolesAllowed;
import javax.annotation.security.RunAs;
import javax.ejb.ConcurrencyManagement;
import javax.ejb.ConcurrencyManagementType;
import javax.ejb.Local;
import javax.ejb.LocalBean;
import javax.ejb.Singleton;
import javax.ejb.Startup;
import javax.ejb.TransactionAttribute;
import javax.ejb.TransactionAttributeType;
import javax.enterprise.event.Observes;
import javax.inject.Inject;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;

import com.google.common.util.concurrent.Striped;

import datawave.configuration.RefreshLifecycle;
import datawave.configuration.spring.SpringBean;
import datawave.core.common.zookeeper.CloseableListener;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;
import datawave.core.common.zookeeper.ZkPojoPublisherImpl;

/**
 * The implementation of {@link QueryLimiter}.
 */
@RunAs("InternalUser")
@RolesAllowed({"AuthorizedUser", "AuthorizedQueryServer", "InternalUser", "Administrator", "JBossAdministrator"})
@DeclareRoles({"AuthorizedUser", "AuthorizedQueryServer", "InternalUser", "Administrator", "JBossAdministrator"})
@Local(QueryLimiter.class)
@LocalBean
@Singleton
@Startup
// Concurrent access is managed directly in the methods via the ReadWriteLock.
@ConcurrencyManagement(ConcurrencyManagementType.BEAN)
public class QueryLimiterImpl implements QueryLimiter {

    private static final Logger log = LoggerFactory.getLogger(QueryLimiterImpl.class);

    /**
     * Represents the state of a {@link QueryLimiterImpl}.
     */
    public enum State {
        /**
         * The query limiter is uninitialized. {@link #setup()} has not yet been called.
         */
        UNINITIALIZED,

        /**
         * The query limiter is ready. {@link #setup()} has been called with success.
         */
        READY,

        /**
         * The query limiter is in a failed state. {@link #setup()} was called, and an error occurred.
         */
        FAILED,

        /**
         * The query limiter is applying updated configuration, either from a Spring CDI refresh or from a query limit configuration published via the query
         * limit configuration publisher.
         */
        UPDATING,

        /**
         * The query limiter is in a closed state. {@link #close()} was called.
         */
        CLOSED
    }

    /**
     * The pool size for {@link #stripedLocks}.
     */
    private static final int LOCK_POOL_SIZE = 64;

    /**
     * Create a pool of 64 locks distributed by the key's hash. This will be used to obtain locks for individual query IDs when tracking new queries via
     * {@link #markActive(String, String, String, String)} in order to prevent concurrent writes to Zookeeper for the same query ID.
     */
    private final Striped<Lock> stripedLocks = Striped.lock(LOCK_POOL_SIZE);

    /**
     * The Zookeeper client.
     */
    private CuratorFramework zkClient;

    /**
     * Whether {@link #zkClient} is currently connected to Zookeeper, as reported by {@link #connectionStateListener}.
     */
    private final AtomicBoolean zkConnected = new AtomicBoolean(false);

    /**
     * A listener that tracks whether {@link #zkClient} is connected to Zookeeper. While disconnected, limit checks and query tracking fail open rather than
     * blocking on Zookeeper operations until they time out. This listener runs on Curator's event thread and must not acquire {@link #lock}.
     */
    private final ConnectionStateListener connectionStateListener = (client, newState) -> {
        boolean isConnected = newState.isConnected();
        zkConnected.set(isConnected);
        if (isConnected) {
            log.info("Zookeeper connection state changed to {}", newState);
        } else {
            log.warn("Zookeeper connection state changed to {}, limits will not be enforced and queries will not be tracked until reconnected", newState);
        }
    };

    /**
     * The configuration for this {@link QueryLimiterImpl}.
     */
    @Inject
    @SpringBean(name = "queryLimiterConfig")
    @SuppressWarnings("CdiInjectionPointsInspection")
    private QueryLimiterImplConfiguration config;

    @Inject
    @SuppressWarnings("CdiInjectionPointsInspection")
    private ApplicationContext applicationContext;

    /**
     * Creates new, unconfigured publishers of {@link QueryLimitConfiguration} updates. This exists only so that tests can wire in mock publishers; it is never
     * changed outside of tests.
     */
    private Supplier<ZkPojoPublisherImpl<QueryLimitConfiguration>> limitConfigPublisherFactory = () -> new ZkPojoPublisherImpl<>(QueryLimitConfiguration.class);

    /**
     * The publisher of {@link QueryLimitConfiguration} updates. Created from {@link QueryLimiterImplConfiguration#getLimitConfigPublisherConfiguration()}, and
     * null if that is null or the limiter is not active.
     */
    private ZkPojoPublisherImpl<QueryLimitConfiguration> limitConfigPublisher;

    /**
     * Publishers that have been replaced or are no longer needed, and must be shut down. A publisher holds its own lock while supplying updates to the
     * listener, which acquires {@link #lock}, so a publisher must never be shut down while holding the write lock. See {@link #shutdownRetiredPublishers()}.
     */
    private final Queue<ZkPojoPublisherImpl<QueryLimitConfiguration>> retiredPublishers = new ConcurrentLinkedQueue<>();

    /**
     * The cache of query heartbeats.
     */
    private QueryHeartbeatCache heartbeatCache;

    /**
     * Provides configured limits for users, systems, and query logic groups.
     */
    private LimitProvider limitProvider;

    /**
     * The tracker responsible for interfacing with Zookeeper.
     */
    private ActiveQueryTracker activeQueryTracker;

    /**
     * The listener for updates to the query limits.
     */
    private CloseableListener limitUpdateListener;

    /**
     * Set the configuration for this {@link QueryLimiterImpl}. The configuration within will not be applied until {@link #setup()} is called.
     *
     * @param config
     *            the configuration
     */
    public void setConfiguration(QueryLimiterImplConfiguration config) {
        lock.writeLock().lock();
        try {
            // Make a deep copy to be safe from external modifications.
            this.config = config == null ? null : new QueryLimiterImplConfiguration(config);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * A lock used to block access to operations for this {@link QueryLimiterImpl} while {@link #setup()} or {@link #close()} is executing.
     */
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    /**
     * The current state of the {@link QueryLimiterImpl}.
     */
    private final AtomicReference<State> state = new AtomicReference<>(State.UNINITIALIZED);

    /**
     * Set up this {@link QueryLimiterImpl} instance.
     */
    @PostConstruct
    public void setup() {
        log.debug("Setting up limiter");
        // Connect a new Zookeeper client and set up a new limit configuration publisher before obtaining the write lock, if they are needed.
        QueryLimiterImplConfiguration currentConfig = getConfig();
        PreparedZkClient preparedZkClient = prepareZkClient(currentConfig);
        PreparedPublisher preparedPublisher = preparePublisher(currentConfig);
        try {
            lock.writeLock().lock();
            try {
                // Attempt to activate the limiter.
                activate(preparedZkClient, preparedPublisher);
            } finally {
                lock.writeLock().unlock();
            }
        } finally {
            closeIfUnused(preparedZkClient);
            shutdownIfUnused(preparedPublisher);
            shutdownRetiredPublishers();
        }
    }

    /**
     * Apply refreshed configuration after Spring and the refreshable CDI scope have finished refreshing.
     *
     * @param lifecycle
     *            the refresh lifecycle event
     */
    @TransactionAttribute(TransactionAttributeType.NOT_SUPPORTED)
    public void onRefresh(@Observes RefreshLifecycle lifecycle) {
        if (lifecycle == RefreshLifecycle.COMPLETE) {
            log.debug("Spring CDI refresh triggered");
            if (getState() == State.CLOSED) {
                log.debug("Limiter is in a closed state, nothing to do");
                return;
            }
            // Fetch the refreshed configuration. Connect a new Zookeeper client and set up a new limit configuration publisher if the refreshed configuration
            // needs them, before obtaining the write lock. This will reduce the amount of time we are holding the write lock.
            QueryLimiterImplConfiguration refreshedConfig = applicationContext.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class);
            PreparedZkClient preparedZkClient = prepareZkClient(refreshedConfig);
            PreparedPublisher preparedPublisher = preparePublisher(refreshedConfig);
            try {
                lock.writeLock().lock();
                try {
                    // Check the state again, since the limiter may have been closed while the Zookeeper client was connecting.
                    if (getState() != State.CLOSED) {
                        log.debug("Refreshing configuration, Zookeeper-dependent resources will not be affected");
                        // Put the limiter in an UPDATING state.
                        setState(State.UPDATING);
                        // Update the configuration.
                        setConfiguration(refreshedConfig);
                        // Reactivate the limiter to recreate the limit provider, and replace the limit configuration publisher if its configuration changed.
                        activate(preparedZkClient, preparedPublisher);
                    } else {
                        log.debug("Limiter is in a closed state, nothing to do");
                    }
                } finally {
                    lock.writeLock().unlock();
                }
            } finally {
                closeIfUnused(preparedZkClient);
                shutdownIfUnused(preparedPublisher);
                shutdownRetiredPublishers();
            }
        }
    }

    /**
     * Attempt to activate this {@link QueryLimiterImpl} instance.
     *
     * @param preparedZkClient
     *            a Zookeeper client connected before obtaining the write lock, to be used if a new Zookeeper client is needed. May be null.
     * @param preparedPublisher
     *            a limit configuration publisher set up before obtaining the write lock, to be used if a new publisher is needed. May be null.
     */
    private void activate(PreparedZkClient preparedZkClient, PreparedPublisher preparedPublisher) {
        lock.writeLock().lock();
        try {
            log.debug("Activating limiter with configuration {}", this.config);

            checkNotNull(this.config, "Limiter configuration cannot be null");
            checkNotNull(this.config.getMode(), "Limiter mode cannot be null");

            // Do nothing if the query limiter mode is DISABLED. All methods will effectively become no-ops.
            if (config.getMode() == QueryLimiterMode.DISABLED) {
                log.debug("Limiter mode is {}, deactivating limiter", config.getMode());
                deactivate(State.READY);
                retireLimitConfigPublisher();
                closeZookeeperResources();
            } else {
                log.debug("Limiter mode is {}, activating limiter", config.getMode());
                // Otherwise, initialize the underlying resources.
                initLimitConfigPublisher(preparedPublisher);
                listenForLimitUpdates();
                initLimitProvider();
                initZkClient(preparedZkClient);
                initHeartbeatCache();
                initActiveQueryTracker();
            }

            setState(State.READY);
        } catch (Exception e) {
            log.error("Failed to activate limiter", e);
            // Deactivate the query limiter with a failed state.
            deactivate(State.FAILED);
            // If no heartbeats exist, we can close the Zookeeper client and any resources dependent on it. Heartbeats can only be created and added to the
            // cache via methods in this limiter that are guarded by a read lock. The write lock for this activate method will block those methods, so it is
            // safe to use the heartbeat cache's current status to determine whether to close Zookeeper-dependent resources.
            if (this.heartbeatCache == null || this.heartbeatCache.isEmpty()) {
                log.debug("No heartbeats are currently tracked, closing Zookeeper resources");
                closeZookeeperResources();
            }
            throw new RuntimeException("Failed to activate limiter", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Initialize the limit configuration publisher if one is configured. If the publisher configuration changed, the current publisher is retired first, so
     * that a failure to set up the new publisher leaves no publisher behind. If no publisher is configured, creation of the publisher is skipped.
     *
     * @param preparedPublisher
     *            a publisher set up before obtaining the write lock, or the error that occurred while setting it up. May be null, in which case a new publisher
     *            is set up while holding the write lock.
     */
    private void initLimitConfigPublisher(PreparedPublisher preparedPublisher) {
        lock.writeLock().lock();
        try {
            ZkPojoPublisherConfiguration publisherConfig = this.config.getLimitConfigPublisherConfiguration();
            // Compare against the publisher's own configuration, since this.config may have been replaced since the publisher was set up.
            if (this.limitConfigPublisher != null && Objects.equals(publisherConfig, this.limitConfigPublisher.getConfiguration())) {
                log.debug("Limit configuration publisher configuration is unchanged, skipping initialization");
                return;
            }

            retireLimitConfigPublisher();

            if (publisherConfig == null) {
                log.debug("No limit configuration publisher is configured, skipping initialization");
                return;
            }

            if (preparedPublisher != null && Objects.equals(preparedPublisher.config, publisherConfig)) {
                // Use the publisher set up before obtaining the write lock, or throw the error that occurred while setting it up.
                if (preparedPublisher.error != null) {
                    throw preparedPublisher.error;
                }
                this.limitConfigPublisher = preparedPublisher.publisher;
                preparedPublisher.used = true;
            } else {
                // A publisher was not set up for this configuration before obtaining the write lock, e.g. because another thread retired it in the meantime.
                log.debug("No limit configuration publisher was prepared, setting up while holding the write lock");
                this.limitConfigPublisher = createLimitConfigPublisher(publisherConfig);
            }
        } catch (Exception e) {
            log.error("Failed to initialize limit configuration publisher", e);
            throw new QueryLimitException("Failed to initialize limit configuration publisher", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Read the current configuration.
     *
     * @return the configuration, possibly null
     */
    private QueryLimiterImplConfiguration getConfig() {
        lock.readLock().lock();
        try {
            return this.config;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * If activation with the given configuration will need a new limit configuration publisher, set one up. This must be called without holding the write lock,
     * since setting up a publisher waits for Zookeeper. Any error that occurs is returned within the result rather than thrown, so that it is reported by
     * {@link #initLimitConfigPublisher(PreparedPublisher)}. The caller must pass the result to {@link #shutdownIfUnused(PreparedPublisher)} after activation.
     *
     * @param config
     *            the configuration that will be activated
     * @return the prepared publisher, or null if a new publisher is not needed
     */
    private PreparedPublisher preparePublisher(QueryLimiterImplConfiguration config) {
        ZkPojoPublisherConfiguration publisherConfig;
        lock.readLock().lock();
        try {
            // A new publisher is not needed if the limiter will be disabled, or activation will fail before needing it, or none is configured, or the current
            // publisher has the same configuration.
            if (config == null || config.getMode() == null || config.getMode() == QueryLimiterMode.DISABLED
                            || config.getLimitConfigPublisherConfiguration() == null) {
                return null;
            }
            publisherConfig = config.getLimitConfigPublisherConfiguration();
            if (this.limitConfigPublisher != null && publisherConfig.equals(this.limitConfigPublisher.getConfiguration())) {
                return null;
            }
        } finally {
            lock.readLock().unlock();
        }

        try {
            return new PreparedPublisher(publisherConfig, createLimitConfigPublisher(publisherConfig), null);
        } catch (Exception e) {
            return new PreparedPublisher(publisherConfig, null, e);
        }
    }

    /**
     * Create and set up a new limit configuration publisher. This waits for the publisher to connect to Zookeeper and initialize its caches.
     *
     * @param publisherConfig
     *            the publisher configuration
     * @return the publisher
     */
    private ZkPojoPublisherImpl<QueryLimitConfiguration> createLimitConfigPublisher(ZkPojoPublisherConfiguration publisherConfig) {
        log.debug("Setting up limit configuration publisher with configuration {}", publisherConfig);
        ZkPojoPublisherImpl<QueryLimitConfiguration> publisher = limitConfigPublisherFactory.get();
        publisher.setConfiguration(publisherConfig);
        // The publisher shuts itself down if setup fails.
        publisher.setup();
        return publisher;
    }

    /**
     * Shut down the prepared publisher if it was not used by activation, e.g. because activation failed before needing it, or the limiter was closed in the
     * meantime. Must not be called while holding the write lock.
     *
     * @param preparedPublisher
     *            the prepared publisher, may be null
     */
    private void shutdownIfUnused(PreparedPublisher preparedPublisher) {
        if (preparedPublisher != null && preparedPublisher.publisher != null && !preparedPublisher.used) {
            log.debug("Shutting down unused prepared limit configuration publisher");
            shutdown(preparedPublisher.publisher);
        }
    }

    /**
     * Close the limit update listener, and queue the current limit configuration publisher to be shut down by {@link #shutdownRetiredPublishers()}.
     */
    private void retireLimitConfigPublisher() {
        lock.writeLock().lock();
        try {
            closeLimitUpdateListener();
            if (this.limitConfigPublisher != null) {
                log.debug("Retiring limit configuration publisher");
                this.retiredPublishers.add(this.limitConfigPublisher);
                this.limitConfigPublisher = null;
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Shut down any retired limit configuration publishers. Must not be called while holding the write lock, see {@link #retiredPublishers}.
     */
    private void shutdownRetiredPublishers() {
        ZkPojoPublisherImpl<QueryLimitConfiguration> publisher;
        while ((publisher = this.retiredPublishers.poll()) != null) {
            log.debug("Shutting down retired limit configuration publisher");
            shutdown(publisher);
        }
    }

    private void shutdown(ZkPojoPublisherImpl<QueryLimitConfiguration> publisher) {
        try {
            publisher.shutdown();
        } catch (Exception e) {
            log.error("Error shutting down limit configuration publisher", e);
        }
    }

    /**
     * Listen for updates to the {@link QueryLimitConfiguration} from {@link #limitConfigPublisher}.
     */
    private void listenForLimitUpdates() {
        lock.writeLock().lock();
        try {
            // Do not recreate the listener if it already exists. This only needs to be recreated when the publisher is replaced.
            if (this.limitUpdateListener == null) {
                if (this.limitConfigPublisher != null) {
                    log.debug("Creating listener for query limit configuration updates");
                    Consumer<QueryLimitConfiguration> updateConsumer = createLimitUpdateConsumer();
                    this.limitUpdateListener = this.limitConfigPublisher.createListener(updateConsumer);
                } else {
                    log.debug("No query limit configuration publisher, unable to listen for query limit configuration updates");
                }
            } else {
                log.debug("Already listening for query limit configuration updates, skipping initialization");
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Create a {@link Consumer} that will accept a new {@link QueryLimitConfiguration} and apply the updated limits to this limiter. The consumer throws a
     * {@link ConfigurationUpdateException} if the update cannot be applied, so that {@link #limitConfigPublisher} records the failure in its publish attempt.
     * This occurs if the new configuration is null or invalid, the limiter is not in state {@link State#READY} or {@link State#FAILED}, the limiter
     * configuration is null, the limiter mode is {@link QueryLimiterMode#DISABLED}, or the limiter fails to re-activate after applying the new configuration.
     * Applying an update to a {@link State#FAILED} limiter re-attempts its activation, even if the new configuration is identical to the current configuration.
     *
     * @return the new consumer
     */
    private Consumer<QueryLimitConfiguration> createLimitUpdateConsumer() {
        return newConfig -> {
            // A failed limiter may need a new Zookeeper client to recover. If so, connect it before obtaining the write lock.
            PreparedZkClient preparedZkClient = (newConfig != null && getState() == State.FAILED) ? prepareZkClient(withLimits(newConfig)) : null;
            lock.writeLock().lock();
            try {
                log.debug("Received query limit configuration update from publisher: {}", newConfig);

                // The publisher will log any exception thrown below and record it as part of the publish attempt.
                if (newConfig == null) {
                    log.warn("New query limit configuration is null, cannot apply query limit update");
                    throw new ConfigurationUpdateException("New query limit configuration is null, cannot apply query limit update");
                } else if (getState() != State.READY && getState() != State.FAILED) {
                    // Do not apply an update to a limiter that is not ready or failed. An update may allow a failed limiter to recover.
                    State state = getState();
                    log.warn("Query limiter has state {}, cannot apply query limit update to limiter that is not in state {} or {}", state, State.READY,
                                    State.FAILED);
                    throw new ConfigurationUpdateException("Query limiter has state " + state
                                    + ", cannot apply query limit update to limiter that is not in state " + State.READY + " or " + State.FAILED);
                } else if (this.config == null) {
                    // Do not apply an update to a limiter without a configuration.
                    log.warn("Limiter configuration is null, cannot apply query limit update");
                    throw new ConfigurationUpdateException("Limiter configuration is null, cannot apply query limit update");
                } else if (this.config.getMode() == QueryLimiterMode.DISABLED) {
                    // Do not apply an update to a limiter that is disabled.
                    log.warn("Query limiter mode is {}, cannot apply query limit update", QueryLimiterMode.DISABLED);
                    throw new ConfigurationUpdateException("Query limiter mode is " + QueryLimiterMode.DISABLED + ", cannot apply query limit update");
                } else {
                    // Make a deep copy to be safe from external modifications, e.g. by other listeners supplied the same instance. Use the copy for all checks
                    // below, since copying normalizes the configuration (e.g. null lists become empty) in the same way as the currently applied configuration.
                    QueryLimitConfiguration newConfigCopy = newConfig.deepCopy();
                    try {
                        // If the limiter is ready and the new limits are identical to the old limits, there's nothing to do. If the limiter failed, re-attempt
                        // activation even with identical limits, since it may have failed for a reason other than the limits, e.g. a Zookeeper outage.
                        if (getState() == State.READY && newConfigCopy.equals(config.getLimitConfiguration())) {
                            log.debug("New query limit configuration is identical to old configuration, nothing to do");
                            return;
                        }
                        // Verify we can create a limit provider from the given configuration. The constructor will throw an exception if it is invalid.
                        new LimitProvider(newConfigCopy);
                    } catch (Exception e) {
                        log.warn("Cannot apply update for an invalid query limit configuration");
                        throw new ConfigurationUpdateException("Cannot apply update for an invalid query limit configuration", e);
                    }
                    try {
                        log.debug("Applying query limit update and re-activating");
                        // Put the limiter in an UPDATING state.
                        setState(State.UPDATING);
                        // At this point we know we were given a valid query limit configuration. Update the query limiter config.
                        this.config.setLimitConfiguration(newConfigCopy);
                        // Re-activate the query limiter to reinitialize the limit provider from the new limit config. If activation failed before due to an
                        // invalid query limit config, this will ensure resources like the zookeeper client and heartbeat cache are initialized.
                        // The publisher configuration is unchanged, so the current publisher is kept.
                        activate(preparedZkClient, null);
                    } catch (Exception e) {
                        // If an error occurs, it will be for a reason other than the new query limit configuration, e.g. an invalid Zookeeper client config.
                        log.error("Failed to re-activate query limiter after query limit config update");
                        throw new ConfigurationUpdateException("Failed to re-activate query limiter after query limit config update", e);
                    }
                }
            } finally {
                lock.writeLock().unlock();
                closeIfUnused(preparedZkClient);
            }
        };
    }

    /**
     * Initialize the limit provider.
     */
    private void initLimitProvider() {
        lock.writeLock().lock();
        try {
            log.debug("Creating limit providers from query limit configuration {}", this.config.getLimitConfiguration());
            this.limitProvider = new LimitProvider(this.config.getLimitConfiguration());
        } catch (Exception e) {
            log.error("Failed to initialize limit provider", e);
            throw new QueryLimitException("Failed to initialize limit provider", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Initialize the Zookeeper client. This should only be done once in a {@link QueryLimiterImpl}'s lifetime.
     *
     * @param preparedZkClient
     *            a Zookeeper client connected before obtaining the write lock, or the error that occurred while connecting it. May be null, in which case a new
     *            client is connected while holding the write lock.
     */
    private void initZkClient(PreparedZkClient preparedZkClient) {
        lock.writeLock().lock();
        try {
            // Initialize the Zookeeper client only if it hasn't been initialized yet.
            if (this.zkClient == null) {
                if (preparedZkClient != null) {
                    // Use the client connected before obtaining the write lock, or throw the error that occurred while connecting it.
                    if (preparedZkClient.error != null) {
                        throw preparedZkClient.error;
                    }
                    this.zkClient = preparedZkClient.client;
                    preparedZkClient.used = true;
                } else {
                    // A client was not connected before obtaining the write lock, e.g. because another thread closed the Zookeeper client in the meantime.
                    log.debug("No Zookeeper client was prepared, connecting while holding the write lock");
                    this.zkClient = createZkClient(this.config);
                }

                // Track the connection state. Register the listener before reading the current state, since Curator will not notify a listener added after
                // the client has already connected.
                this.zkClient.getConnectionStateListenable().addListener(connectionStateListener);
                this.zkConnected.set(this.zkClient.getZookeeperClient().isConnected());
            } else {
                log.debug("Zookeeper client already exists, skipping initialization");
            }
        } catch (Exception e) {
            log.error("Failed to initialize Zookeeper client", e);
            // If an error occurred, ensure the Zookeeper client is closed to avoid leaking the connection.
            closeZkClient();
            throw new QueryLimitException("Failed to initialize Zookeeper client", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Return a copy of the current configuration with the given limits, or null if there is no current configuration.
     *
     * @param limitConfig
     *            the limits
     * @return the copy, possibly null
     */
    private QueryLimiterImplConfiguration withLimits(QueryLimitConfiguration limitConfig) {
        lock.readLock().lock();
        try {
            if (this.config == null) {
                return null;
            }
            QueryLimiterImplConfiguration copy = new QueryLimiterImplConfiguration(this.config);
            copy.setLimitConfiguration(limitConfig);
            return copy;
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * If activation with the given configuration will need a new Zookeeper client, connect one and wait for it to connect. This must be called without holding
     * the write lock, so that other threads are not blocked while waiting for Zookeeper. Any error that occurs is returned within the result rather than
     * thrown, so that it is reported by {@link #initZkClient(PreparedZkClient)} at the same point of activation as it would be otherwise. The caller must pass
     * the result to {@link #closeIfUnused(PreparedZkClient)} after activation.
     *
     * @param config
     *            the configuration that will be activated
     * @return the prepared client, or null if a new client is not needed
     */
    private PreparedZkClient prepareZkClient(QueryLimiterImplConfiguration config) {
        lock.readLock().lock();
        try {
            // A new client is not needed if the limiter will be disabled, or activation will fail before needing it, or a client already exists.
            if (config == null || config.getMode() == null || config.getMode() == QueryLimiterMode.DISABLED || this.zkClient != null) {
                return null;
            }
        } finally {
            lock.readLock().unlock();
        }

        // Activation will also fail before needing a client if the limits are invalid. Check them first so that activation fails fast rather than after
        // waiting for a client to connect.
        try {
            new LimitProvider(config.getLimitConfiguration());
        } catch (Exception e) {
            log.debug("Query limit configuration is invalid, skipping creation of Zookeeper client", e);
            return null;
        }

        try {
            return new PreparedZkClient(createZkClient(config), null);
        } catch (Exception e) {
            return new PreparedZkClient(null, e);
        }
    }

    /**
     * Create a new Zookeeper client from the given configuration, and wait for it to connect.
     *
     * @param config
     *            the configuration
     * @return the connected client
     * @throws Exception
     *             if the configuration is invalid, or the client fails to connect within the configured timeout
     */
    private CuratorFramework createZkClient(QueryLimiterImplConfiguration config) throws Exception {
        log.debug("Creating Zookeeper client with namespace {} and client connect timeout of {} {} using client builder {}",
                        QueryLimiterUtils.ZOOKEEPER_NAMESPACE, config.getZkClientConnectTimeout(), config.getZkClientConnectTimeoutUnit(),
                        config.getZkClientBuilder());

        checkNotNull(config.getZkClientBuilder(), "Zookeeper client builder cannot be null");
        checkArgument(config.getZkClientConnectTimeout() > 0, "Zookeeper client connect timeout must be greater than 0");
        checkNotNull(config.getZkClientConnectTimeoutUnit(), "Zookeeper client connect timeout unit cannot be null");

        // @formatter:off
        return config.getZkClientBuilder()
                        .duplicate()
                        .setNamespace(QueryLimiterUtils.ZOOKEEPER_NAMESPACE)
                        .buildAndStart(config.getZkClientConnectTimeout(), config.getZkClientConnectTimeoutUnit());
        // @formatter:on
    }

    /**
     * Close the prepared Zookeeper client if it was not used by activation, e.g. because activation failed before needing it or another thread initialized a
     * client first.
     *
     * @param preparedZkClient
     *            the prepared client, may be null
     */
    private void closeIfUnused(PreparedZkClient preparedZkClient) {
        if (preparedZkClient != null && preparedZkClient.client != null && !preparedZkClient.used) {
            log.debug("Closing unused prepared Zookeeper client");
            try {
                preparedZkClient.client.close();
            } catch (Exception e) {
                log.error("Error closing unused prepared Zookeeper client", e);
            }
        }
    }

    /**
     * Initialize the heartbeat cache. This should only be done once in a {@link QueryLimiterImpl}'s lifetime.
     */
    private void initHeartbeatCache() {
        lock.writeLock().lock();
        try {
            // Initialize the heart beat cache only if it hasn't been initialized yet.
            if (heartbeatCache == null) {
                log.debug("Creating heartbeat cache with periodic cleanup of stopped heartbeats every {} {}", config.getHeartbeatCleanupInterval(),
                                config.getHeartbeatCleanupIntervalUnit());
                this.heartbeatCache = new QueryHeartbeatCache(this.config.getHeartbeatCleanupInterval(), this.config.getHeartbeatCleanupIntervalUnit());
            } else {
                log.debug("Heartbeat cache already exists, skipping initialization");
            }
        } catch (Exception e) {
            log.error("Failed to initialize heartbeat cache", e);
            throw new QueryLimitException("Failed to initialize heartbeat cache", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Initialize the active query tracker. This should only be done in conjunction with initializing the Zookeeper client.
     */
    private void initActiveQueryTracker() {
        lock.writeLock().lock();
        try {
            if (activeQueryTracker == null) {
                log.debug("Creating active query tracker");
                this.activeQueryTracker = new ActiveQueryTracker(this.zkClient, config.getNodeCreationTimeout(), config.getNodeCreationTimeoutUnit());
            } else {
                log.debug("Active query tracker already exists, skipping initialization");
            }
        } catch (Exception e) {
            log.error("Failed to initialize active query tracker", e);
            throw new QueryLimitException("Failed to initialize active query tracker", e);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Deactivate this {@link QueryLimiterImpl} without closing tracking resources, so existing heartbeats can survive a failed reconfiguration.
     */
    private void deactivate(State newState) {
        lock.writeLock().lock();
        try {
            log.debug("Deactivating limiter.");
            setState(newState);
            // Nullify the limit provider.
            this.limitProvider = null;
        } catch (Exception e) {
            log.error("Error when deactivating limiter", e);
            throw e;
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Close this {@link QueryLimiterImpl} and releases its resources. Calling this method will result in the deletion of all ephemeral nodes used to track
     * active queries in Zookeeper.
     */
    @PreDestroy
    public void close() {
        lock.writeLock().lock();
        try {
            log.debug("Shutting down limiter");
            deactivate(State.CLOSED);
            retireLimitConfigPublisher();
            closeZookeeperResources();
        } finally {
            lock.writeLock().unlock();
        }
        shutdownRetiredPublishers();
    }

    /**
     * Close the listener for updates to the query limit configuration, and remove it from the query limit configuration publisher.
     */
    private void closeLimitUpdateListener() {
        // Clean up the limit update listener.
        log.debug("Closing limit update listener.");
        if (this.limitUpdateListener != null) {
            try {
                this.limitUpdateListener.close();
            } catch (Exception e) {
                log.warn("Error when closing limit config update listener", e);
            }
            if (this.limitConfigPublisher != null) {
                try {
                    this.limitConfigPublisher.removeListener(this.limitUpdateListener);
                } catch (Exception e) {
                    log.warn("Error when removing listener from limit config update publisher", e);
                }
            } else {
                // If for some very weird reason, the query limit config publisher is null, calling close() on the listener should still eventually result in
                // the publisher evicting it internally if it is still around. A closed listener will ignore all future updates.
                log.warn("Limit config update publisher was null, unable to manually remove listener from it. The publisher will eventually clean up the "
                                + "closed listener.");
            }
            this.limitUpdateListener = null;
        }
    }

    /**
     * Close tracking resources that depend on a connection to Zookeeper, stopping heartbeats before closing the Zookeeper client. The Zookeeper client will be
     * closed after closing all other dependent resources.
     */
    private void closeZookeeperResources() {
        lock.writeLock().lock();
        try {
            log.debug("Closing Zookeeper-dependent resources");

            // Shut down the heartbeat cache, and stop all heartbeats. This needs to be done before closing the Zookeeper client.
            log.debug("Closing heartbeat cache");
            if (this.heartbeatCache != null) {
                try {
                    // If connected, ensure heartbeats in the cache are stopped after they're removed. If not connected, stopping them would block until
                    // Zookeeper is reachable. Skip it, since closing the Zookeeper client below ends its session, and the ephemeral nodes along with it.
                    this.heartbeatCache.close(this.zkConnected.get());
                } catch (Exception e) {
                    log.error("Error when shutting down heartbeat cache", e);
                } finally {
                    this.heartbeatCache = null;
                }
            }

            // Nullify the active query tracker.
            this.activeQueryTracker = null;

            // Close the Zookeeper client.
            closeZkClient();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Close the Zookeeper client.
     */
    private void closeZkClient() {
        lock.writeLock().lock();
        try {
            log.debug("Closing Zookeeper client");
            if (this.zkClient != null) {
                try {
                    this.zkClient.getConnectionStateListenable().removeListener(connectionStateListener);
                    this.zkClient.close();
                } catch (Exception e) {
                    log.error("Error closing Zookeeper client", e);
                } finally {
                    this.zkClient = null;
                    this.zkConnected.set(false);
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Check if the user is allowed to create another query based on the given query logic on the current system. In the case where the given system is null or
     * blank, the system {@value QueryLimiterUtils#EMPTY_SYSTEM_FROM} will be used instead.
     *
     * @param userDn
     *            the user DN
     * @param system
     *            the query system
     * @param queryLogic
     *            the query logic
     * @return the response
     * @throws Exception
     *             if an exception occurs
     * @throws IllegalStateException
     *             if the limiter has never been initialized or has been closed
     * @throws IllegalArgumentException
     *             if the userDn or queryLogic are null or blank
     * @throws QueryLimitException
     *             if an error occurs while checking limits
     */
    @Override
    public QueryLimiterResponse checkLimits(String userDn, String system, String queryLogic) throws Exception {
        userDn = normalizeUserDn(userDn);
        system = normalizeSystem(system);
        queryLogic = normalizeQueryLogic(queryLogic);

        lock.readLock().lock();
        try {
            log.trace("Checking limits - userDn: {}, system: {}, queryLogic: {}", userDn, system, queryLogic);

            // Verify the limiter is ready for use.
            requireReadyState();

            // If limits are enforced, check if any limits have been met.
            if (config.getMode() == QueryLimiterMode.ENFORCE) {
                // Fail open rather than blocking on Zookeeper operations if we are not connected.
                if (!zkConnected.get()) {
                    log.debug("Not connected to Zookeeper, limits will not be checked for userDn: {}, system: {}, queryLogic: {}", userDn, system, queryLogic);
                    return QueryLimiterResponse.hasNotMetLimit();
                }
                LimitChecker checker = new LimitChecker(userDn, system, queryLogic);
                checker.checkLimits();
                if (checker.metLimit) {
                    return QueryLimiterResponse.metLimit(checker.message);
                } else {
                    return QueryLimiterResponse.hasNotMetLimit();
                }
            } else {
                // Otherwise always return no limit met.
                return QueryLimiterResponse.hasNotMetLimit();
            }
        } catch (Exception e) {
            log.error("Error while checking limits for userDn: {}, system: {}, queryLogic:{}", userDn, system, queryLogic, e);
            throw new QueryLimitException("Error while checking limits for userDn: " + userDn + ", system: " + system + ", queryLogic: " + queryLogic, e);
        } finally {
            lock.readLock().unlock();
        }

    }

    /**
     * Track the following information for the given query on Zookeeper for the current system, and count it towards any configured query limits. In the case
     * where the given system is null or blank, the system {@value QueryLimiterUtils#EMPTY_SYSTEM_FROM} will be used instead.
     *
     * @param queryId
     *            the query ID
     * @param userDn
     *            the userDN of the user who submitted the query
     * @param system
     *            the system from
     * @param queryLogic
     *            the queryLogic the query is based on
     * @throws Exception
     *             if an error occurs
     * @throws IllegalStateException
     *             if the limiter has never been initialized or has been closed
     * @throws IllegalArgumentException
     *             if the queryId, userDn, or queryLogic are null or blank
     * @throws QueryLimitException
     *             if an error occurs while marking the query active
     */
    @Override
    public void markActive(String queryId, String userDn, String system, String queryLogic) throws Exception {
        queryId = normalizeQueryId(queryId);
        userDn = normalizeUserDn(userDn);
        system = normalizeSystem(system);
        queryLogic = normalizeQueryLogic(queryLogic);

        lock.readLock().lock();
        try {
            log.trace("Marking query active: queryId={}, userDn={}, system={}, queryLogic={}", queryId, userDn, system, queryLogic);

            // Verify the limiter is ready for use.
            requireReadyState();

            // Track the query information only if
            QueryLimiterMode mode = config.getMode();
            if (mode.isTrackingEnabled()) {
                // Fail open rather than blocking on Zookeeper operations if we are not connected. The query will not count towards any limits.
                if (!zkConnected.get()) {
                    log.debug("Not connected to Zookeeper, query {} will not be marked active", queryId);
                    return;
                }
                boolean systemCountsTowardsUserLimits = limitProvider.systemCountsAgainstUserLimit(system);
                QueryHeartbeat heartbeat;
                // Get a lock mapped to the query ID. This will prevent write clashes across same EJB Container ecosystem, but not across distributed systems.
                // Due to the nature of UUID, the chances for UUID collisions after generating a new id is vanishingly small. However, if a situation arises
                // where it is necessary to lock access to the same query ID across all distributed systems, a different approach will be needed.
                Lock queryIdLock = stripedLocks.get(queryId);
                queryIdLock.lock();
                try {
                    heartbeat = activeQueryTracker.trackQuery(queryId, userDn, system, queryLogic, systemCountsTowardsUserLimits);
                } finally {
                    queryIdLock.unlock();
                }
                // Store the heartbeat into the cache. This acts as a means to keep the connection to Zookeeper alive for the ephemeral nodes stored in the
                // heartbeat.
                try {
                    heartbeatCache.put(heartbeat);
                } catch (Exception e) {
                    log.error("Failed to add heartbeat for query {} to the heartbeat cache, stopping heartbeat", queryId, e);
                    try {
                        // Ensure the heartbeat is not left in the cache, and stop it so that its nodes are deleted from Zookeeper rather than left counting
                        // towards limits. Removing by query ID is safe since trackQuery() fails if the query ID is already tracked.
                        heartbeatCache.stopAndRemove(queryId);
                        heartbeat.stopWithoutNotifyingListener();
                    } catch (Exception cleanupException) {
                        e.addSuppressed(cleanupException);
                    }
                    throw new QueryLimitException("Failed to add heartbeat for query " + queryId + " to the heartbeat cache, query will not be tracked", e);
                }
            } else {
                log.trace("Query tracking is not enabled for mode {}, query {} will not be marked active", mode, queryId);
            }
        } catch (Exception e) {
            log.error("Error while marking query {} active", queryId, e);
            throw new QueryLimitException("Error while marking query " + queryId + " active", e);
        } finally {
            lock.readLock().unlock();
        }

    }

    /**
     * Fetch the set of query IDs for queries considered to be actively running by the this {@link QueryLimiterImpl}.
     *
     * @return the set of IDs for active queries
     * @throws IllegalStateException
     *             if the limiter has never been initialized or has been closed
     * @throws QueryLimitException
     *             if an error occurs while fetching active queries
     */
    @Override
    public Set<String> getActiveQueries() {
        lock.readLock().lock();
        try {
            // Verify the limiter is ready for use.
            requireReadyState();
            if (config.getMode() != QueryLimiterMode.DISABLED) {
                return heartbeatCache.getQueryIds();
            } else {
                return Set.of();
            }
        } catch (Exception e) {
            log.error("Error while fetching active queries", e);
            throw new QueryLimitException("Error while fetching active queries", e);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Clear the information for each of the given queries from Zookeeper, and stop counting them towards any configured query limits.
     *
     * @param queryIds
     *            the query IDs
     * @throws IllegalStateException
     *             if the limiter has never been initialized or has been closed
     * @throws IllegalArgumentException
     *             if the collection is null
     * @throws QueryLimitException
     *             if an error occurs while marking queries inactive
     */
    @Override
    public void markInactive(Collection<String> queryIds) {
        checkNotNull(queryIds, "queryIds cannot be null");
        Set<String> normalizedQueryIds = queryIds.stream().map(QueryLimiterUtils::normalizeQueryId).collect(Collectors.toSet());
        lock.readLock().lock();
        try {
            log.trace("Stop counting queries towards limits: {}", normalizedQueryIds);
            // Verify the limiter is ready for use.
            requireReadyState();
            if (config.getMode() != QueryLimiterMode.DISABLED) {
                heartbeatCache.stopAndRemove(normalizedQueryIds);
            } else {
                log.trace("Query limiter is {}, nothing to do", QueryLimiterMode.DISABLED);
            }
        } catch (Exception e) {
            log.error("Error while marking queries inactive: {}", normalizedQueryIds, e);
            throw new QueryLimitException("Error while marking queries inactive: " + normalizedQueryIds, e);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Clear the information for the given query from Zookeeper, and stop counting it towards any configured query limits.
     *
     * @param queryId
     *            the query ID
     * @throws IllegalArgumentException
     *             if the queryId is null or blank
     * @throws QueryLimitException
     *             if an error occurs while marking the query inactive
     */
    @Override
    public void markInactive(String queryId) {
        queryId = normalizeQueryId(queryId);
        lock.readLock().lock();
        try {
            log.trace("Stop counting query {} towards limits", queryId);
            // Verify the limiter is ready for use.
            requireReadyState();
            if (config.getMode() != QueryLimiterMode.DISABLED) {
                heartbeatCache.stopAndRemove(queryId);
            } else {
                log.trace("Query limiter is {}, nothing to do", QueryLimiterMode.DISABLED);
            }
        } catch (Exception e) {
            log.error("Error while marking query {} inactive", queryId, e);
            throw new QueryLimitException("Error while marking query " + queryId + " inactive", e);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Throws an {@link IllegalStateException} if the query limiter's state is not {@link State#READY}.
     */
    private void requireReadyState() {
        lock.readLock().lock();
        try {
            if (getState() != State.READY) {
                throw new IllegalStateException("Query limiter is not in a " + State.READY + " state");
            }
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Set the state for this {@link QueryLimiterImpl}.
     *
     * @param newState
     *            the state to set
     */
    private void setState(State newState) {
        lock.writeLock().lock();
        try {
            State oldState = this.state.getAndSet(newState);
            log.debug("Transitioned from state {} to state {}", oldState, newState);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Get the current state for this {@link QueryLimiterImpl}.
     *
     * @return the state
     */
    public State getState() {
        lock.readLock().lock();
        try {
            return state.get();
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * A Zookeeper client connected before obtaining the write lock, or the error that occurred while connecting it.
     */
    private static class PreparedZkClient {

        private final CuratorFramework client;
        private final Exception error;

        /**
         * Whether the client was used as the limiter's Zookeeper client. Only accessed by the thread that prepared the client.
         */
        private boolean used;

        private PreparedZkClient(CuratorFramework client, Exception error) {
            this.client = client;
            this.error = error;
        }
    }

    /**
     * A limit configuration publisher set up before obtaining the write lock, or the error that occurred while setting it up.
     */
    private static class PreparedPublisher {

        private final ZkPojoPublisherConfiguration config;
        private final ZkPojoPublisherImpl<QueryLimitConfiguration> publisher;
        private final Exception error;

        /**
         * Whether the publisher was used as the limiter's publisher. Only accessed by the thread that prepared the publisher.
         */
        private boolean used;

        private PreparedPublisher(ZkPojoPublisherConfiguration config, ZkPojoPublisherImpl<QueryLimitConfiguration> publisher, Exception error) {
            this.config = config;
            this.publisher = publisher;
            this.error = error;
        }
    }

    /**
     * Handles aggregating query totals and checking them against limits.
     */
    private class LimitChecker {

        private final String userDn;
        private final String system;
        private final String queryLogic;

        private boolean metLimit;
        private String message;
        private List<String> distinctQueryLogics;

        public LimitChecker(String userDn, String system, String queryLogic) {
            this.userDn = userDn;
            this.system = system;
            this.queryLogic = queryLogic;
        }

        /**
         * Check against any configured limits, and update whether a limit has been met.
         */
        public void checkLimits() throws Exception {
            // Check against any configured user limits.
            checkUserLimits();
            if (metLimit) {
                return;
            }

            // If no limits were met, check against any system limits.
            checkSystemLimits();
        }

        /**
         * Check the limits configured for the user.
         */
        private void checkUserLimits() throws Exception {
            // If there are custom limits configured for the user, check against them. Otherwise, check against the default user limits.
            if (limitProvider.userHasCustomLimits(userDn)) {
                checkCustomUserLimits();
            } else {
                checkDefaultQueryLogicLimits();
            }
        }

        /**
         * Check against custom user limits.
         */
        private void checkCustomUserLimits() throws Exception {
            UserLimits userLimits = limitProvider.getUserLimits(userDn);
            Map<String,Integer> groupLimits;
            // If the user has custom query logic group limits, check query logic totals against them. Otherwise, check query logic totals against the default
            // query logic group limits.
            if (userLimits.overridesAnyGroupLimits()) {
                groupLimits = userLimits.getBestGroupLimits(queryLogic);
            } else {
                groupLimits = limitProvider.getBestGroupLimits(queryLogic);
            }

            checkUserLimits(groupLimits, userLimits.getQueryLimit());
        }

        /**
         * Check against the default user limit and query logic group limits.
         */
        private void checkDefaultQueryLogicLimits() throws Exception {
            Map<String,Integer> groupLimits = limitProvider.getBestGroupLimits(queryLogic);
            checkUserLimits(groupLimits, limitProvider.getDefaultUserQueryLimit());
        }

        /**
         * Check if user has met the limit for either the target query logic or their max query limit.
         *
         * @param groupLimits
         *            the query logic group limits
         * @param queryLimit
         *            the max allowed queries
         */
        private void checkUserLimits(Map<String,Integer> groupLimits, int queryLimit) throws Exception {
            Set<String> queryLogics = new HashSet<>();
            int totalUserQueries = 0;

            // If groupsLimit is not empty, then we found one or more best-matching groups for the query logic.
            if (!groupLimits.isEmpty()) {
                // Create a set of limit checkers for each query logic group.
                Set<QueryLogicGroupLimitChecker> limitCheckers = getQueryLogicLimitCheckers(groupLimits);

                // Load the distinct query logics, and fetch all query logics that fall within the target groups.
                loadDistinctQueryLogics();
                limitCheckers.forEach(limitChecker -> queryLogics.addAll(limitChecker.matcher.getMatches(distinctQueryLogics)));

                // Fetch the total running queries for each query logic for the user.
                for (String queryLogic : queryLogics) {
                    int totalQueriesForQueryLogic = activeQueryTracker.getTotalUserQueriesForQueryLogic(userDn, queryLogic);
                    // Update each group limit checker with the total. If we met a limit after doing so, update our status and return early.
                    for (QueryLogicGroupLimitChecker limitChecker : limitCheckers) {
                        limitChecker.incrementTotal(queryLogic, totalQueriesForQueryLogic);
                        if (limitChecker.limitMet()) {
                            this.metLimit = true;
                            this.message = "User '" + userDn + "' has reached limit of " + limitChecker.limit + " running queries for query logic group '"
                                            + limitChecker.group + "'";
                            return;
                        }
                    }

                    // Update the current total user queries, and check if we've met a limit. If so, update our status the return early.
                    totalUserQueries += totalQueriesForQueryLogic;
                    if (totalUserQueries >= queryLimit) {
                        this.metLimit = true;
                        this.message = "User '" + userDn + "' has reached limit of " + queryLimit + " running queries";
                        return;
                    }
                }
            }

            // If we've reached this point, we did not meet any user limits configured for the query logic. Check if the total number of queries for the user
            // meets their max query limit. Pass in the query logics we already counted as well as the current total to avoid unnecessary scanning in Zookeeper.
            if (activeQueryTracker.totalUserQueriesMeetsLimit(userDn, queryLimit, queryLogics, totalUserQueries)) {
                this.metLimit = true;
                this.message = "User '" + userDn + "' has reached limit of " + queryLimit + " running queries";
            }
        }

        /**
         * Check if the system has met the limit for either the target query logic or their max query limit.
         */
        private void checkSystemLimits() throws Exception {
            Set<String> queryLogics = new HashSet<>();
            int totalSystemQueries = 0;
            int queryLimit = limitProvider.getDefaultSystemQueryLimit();

            // Check if any custom limits apply for the system.
            Optional<SystemLimits> optional = limitProvider.getSystemLimits(system);
            if (optional.isPresent()) {
                SystemLimits systemLimits = optional.get();
                // If so, update the system query limit to use the custom value.
                queryLimit = systemLimits.getQueryLimit();

                // If the system has any custom query logic group limits, check if the query logic applies to any of the groups.
                if (systemLimits.overridesAnyGroupLimits()) {
                    Map<String,Integer> groupLimits = systemLimits.getBestGroupLimits(queryLogic);
                    // If groupsLimit is not empty, then we found one or more best-matching groups for the query logic.
                    if (!groupLimits.isEmpty()) {
                        // Create a set of limit checkers for each query logic group.
                        Set<QueryLogicGroupLimitChecker> limitCheckers = getQueryLogicLimitCheckers(groupLimits);

                        // Load the distinct query logics, and fetch all query logics that fall within the target groups.
                        loadDistinctQueryLogics();
                        limitCheckers.forEach(limitChecker -> queryLogics.addAll(limitChecker.matcher.getMatches(distinctQueryLogics)));

                        // Fetch the total running queries for each query logic for the system.
                        for (String queryLogic : queryLogics) {
                            int totalQueriesForQueryLogic = activeQueryTracker.getTotalSystemQueriesForQueryLogic(system, queryLogic);
                            // Update each group limit checker with the total. If we met a limit after doing so, update our status and return early.
                            for (QueryLogicGroupLimitChecker limitChecker : limitCheckers) {
                                limitChecker.incrementTotal(queryLogic, totalQueriesForQueryLogic);
                                if (limitChecker.limitMet()) {
                                    this.metLimit = true;
                                    this.message = "System '" + system + "' has reached limit of " + limitChecker.limit
                                                    + " running queries for query logic group '" + limitChecker.group + "'";
                                    return;
                                }
                            }

                            // If the system has a query limit, check if we've reached it.
                            if (queryLimit != QueryLimiterUtils.NO_LIMIT) {
                                // Update the current total system queries, and check if we've met a limit. If so, update our status the return early.
                                totalSystemQueries += totalQueriesForQueryLogic;
                                if (totalSystemQueries >= queryLimit) {
                                    this.metLimit = true;
                                    this.message = "System '" + system + "' has reached limit of " + queryLimit + " running queries";
                                    return;
                                }
                            }
                        }
                    }
                }
            }

            // If we've reached this point, we did not meet any system limits configured for the query logic. Check if the total number of queries for the
            // system meets their max query limit. Pass in the query logics we already counted as well as the current total to avoid unnecessary scanning in
            // Zookeeper.
            if (queryLimit != QueryLimiterUtils.NO_LIMIT) {
                if (activeQueryTracker.totalSystemQueriesMeetsLimit(system, queryLimit, queryLogics, totalSystemQueries)) {
                    this.metLimit = true;
                    this.message = "System '" + system + "' has reached limit of " + queryLimit + " running queries";
                }
            }
        }

        private Set<QueryLogicGroupLimitChecker> getQueryLogicLimitCheckers(Map<String,Integer> groupsToLimits) {
            Set<QueryLogicGroupLimitChecker> checkers = new HashSet<>();

            // If any relevant groups were found, include any other query logics that match against at least one of the relevant groups.
            // We track query logics that we have seen before (on this system and others) in Zookeeper.
            Set<String> groups = groupsToLimits.keySet();
            Map<String,Matcher> groupMatchers = limitProvider.getGroupMatchers(groups);
            for (String group : groups) {
                checkers.add(new QueryLogicGroupLimitChecker(group, groupMatchers.get(group), groupsToLimits.get(group)));
            }

            return checkers;
        }

        /**
         * Load the set of distinct query logics from Zookeeper if not yet loaded.
         */
        private void loadDistinctQueryLogics() {
            if (distinctQueryLogics == null) {
                distinctQueryLogics = activeQueryTracker.getDistinctQueryLogics();
            }
        }
    }

    /**
     * Contains logic for making it easier to aggregate totals against a query logic group limit.
     */
    private static class QueryLogicGroupLimitChecker {

        private final String group;
        private final Matcher matcher;
        private final int limit;
        private int total;

        private QueryLogicGroupLimitChecker(String group, Matcher matcher, int limit) {
            this.group = group;
            this.matcher = matcher;
            this.limit = limit;
        }

        public boolean matches(String queryLogic) {
            return matcher.matches(queryLogic);
        }

        public void incrementTotal(String queryLogic, int total) {
            if (matches(queryLogic)) {
                this.total = this.total + total;
            }
        }

        public boolean limitMet() {
            return total >= limit;
        }

    }
}
