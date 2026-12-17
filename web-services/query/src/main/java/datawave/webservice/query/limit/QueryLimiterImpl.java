package datawave.webservice.query.limit;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeQueryId;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeQueryLogic;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeSystem;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeUserDn;

import java.util.Collection;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.ApplicationContext;

import com.google.common.util.concurrent.Striped;

import datawave.concurrent.ThreadUtils;
import datawave.configuration.RefreshLifecycle;
import datawave.configuration.spring.SpringBean;
import datawave.core.common.zookeeper.ZkMaterializedView;
import datawave.core.common.zookeeper.ZkPojoPublisherConfiguration;
import datawave.core.common.zookeeper.ZkPojoPublisherImpl;
import datawave.core.common.zookeeper.ZkUtils;

/**
 * The implementation of {@link QueryLimiter}. Tracks active queries in Zookeeper and checks new queries against the limits in a
 * {@link QueryLimitConfiguration}.
 * <p>
 * <h2>Mode</h2>
 * <p>
 * The {@link QueryLimiterMode} in the {@link QueryLimiterImplConfiguration} determines which resources are needed:
 * <ul>
 * <li>{@link QueryLimiterMode#DISABLED}: No resources are created. Query tracking and limit checks are no-ops. Switching to this mode closes all
 * Zookeeper-dependent resources and drops this server's tracked queries.</li>
 * <li>{@link QueryLimiterMode#TRACK_ONLY}: Queries are tracked in Zookeeper, but limits are never reported as met.</li>
 * <li>{@link QueryLimiterMode#ENFORCE}: Queries are tracked in Zookeeper, and limits are enforced.</li>
 * </ul>
 * <p>
 * <h2>State</h2>
 * <p>
 * The limiter's {@link State} determines whether it can be used:
 * <ul>
 * <li>{@link State#UNINITIALIZED}: {@link #setup()} has not been called.</li>
 * <li>{@link State#READY}: The last activation succeeded. This is the only state in which the {@link QueryLimiter} methods can be called. They fail with an
 * exception in any other state.</li>
 * <li>{@link State#FAILED}: The last activation failed. The limit provider is cleared, but tracked queries are retained, see below.</li>
 * <li>{@link State#UPDATING}: A new configuration is being applied. This state is only held while holding the write lock, and so is never seen by
 * requests.</li>
 * <li>{@link State#CLOSED}: {@link #close()} was called. {@link #setup()} may be called again to reactivate the limiter.</li>
 * </ul>
 * <p>
 * <h2>Activation</h2>
 * <p>
 * The limiter is activated by {@link #setup()} on startup, by {@link #onRefresh(RefreshLifecycle)} after a Spring CDI refresh, and by a
 * {@link QueryLimitConfiguration} published via the limit configuration publisher. Each activation:
 * <ul>
 * <li>Rebuilds the {@link LimitProvider} from the current limits.</li>
 * <li>Creates the Zookeeper client, {@link QueryHeartbeatCache}, and {@link ActiveQueryTracker} only if they do not exist yet. They are kept across later
 * activations so that tracked queries survive configuration changes.</li>
 * <li>Replaces the limit configuration publisher only if its configuration changed. If the namespace is unchanged, the current publisher is shut down before
 * its replacement is set up, since only one publisher per server may use a namespace. Updates published in between are not received. If the publisher cannot be
 * set up while queries are tracked, the error is logged and activation continues without a publisher.</li>
 * </ul>
 * If an activation fails, the limiter becomes {@link State#FAILED}. Zookeeper-dependent resources are closed only if no queries are tracked, so that tracked
 * queries keep counting towards limits until a later activation succeeds.
 * <p>
 * <h2>Configuration updates</h2>
 * <ul>
 * <li>A Spring CDI refresh via {@link #onRefresh(RefreshLifecycle)} replaces the whole configuration, including any limits applied from a published
 * configuration.</li>
 * <li>A published configuration replaces only the limits. It is rejected if the limiter is not {@link State#READY} or {@link State#FAILED}, if the mode is
 * {@link QueryLimiterMode#DISABLED}, or if its limits are invalid. Publishing to a {@link State#FAILED} limiter re-attempts activation.</li>
 * <li>Published limits are not reloaded on startup, so after a restart or refresh the Spring-configured limits apply until the publisher is triggered
 * again.</li>
 * </ul>
 * <p>
 * <h2>Concurrency</h2>
 * <ul>
 * <li>Requests hold the read lock. Activation and {@link #close()} hold the write lock, and so wait for in-progress requests to finish.</li>
 * <li>A new Zookeeper client, query logic cache, query counts cache, or publisher is set up before obtaining the write lock, so that requests are not blocked
 * while waiting for Zookeeper. A cache is created under the write lock only if the Zookeeper client it was prepared with was replaced in the meantime.</li>
 * <li>Replaced publishers are shut down only after the write lock is released, since a publisher waits for the write lock while supplying an update.</li>
 * <li>While disconnected from Zookeeper, limit checks and query tracking fail open: no limit is reported as met, and new queries are not tracked.</li>
 * </ul>
 * <p>
 * <h2>Shutdown</h2>
 * <p>
 * {@link #close()} shuts down the publisher, stops all heartbeats, and closes the Zookeeper client, which removes this server's tracked queries from Zookeeper.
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
     * Manages the publisher of {@link QueryLimitConfiguration} updates, created from
     * {@link QueryLimiterImplConfiguration#getLimitConfigPublisherConfiguration()}, and the listener registered with it.
     */
    private final LimitConfigPublisherManager limitConfigPublisherManager = new LimitConfigPublisherManager();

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
     * A local mirror cache of the distinct query logics stored in Zookeeper by {@link ActiveQueryTracker}.
     */
    private QueryLogicCache queryLogicCache;

    /**
     * A local mirror cache of the active queries stored in Zookeeper by {@link ActiveQueryTracker}.
     */
    private QueryCountsCache queryCountsCache;

    /**
     * Return the Zookeeper connection string or path to a Zookeeper config file.
     *
     * /** Set the configuration for this {@link QueryLimiterImpl}. The configuration within will not be applied until {@link #setup()} is called.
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
        // Connect a new Zookeeper client, create the Zookeeper caches, and set up a new limit configuration publisher before obtaining the write lock, if they
        // are needed. The caches are declared after the client so that unused caches are closed before an unused client.
        QueryLimiterImplConfiguration currentConfig = getConfig();
        try (PreparedResource<CuratorFramework> preparedZkClient = prepareZkClient(currentConfig);
                        PreparedResource<QueryLogicCache> preparedQueryLogicCache = prepareQueryLogicCache(currentConfig, preparedZkClient);
                        PreparedResource<QueryCountsCache> preparedQueryCountsCache = prepareQueryCountsCache(currentConfig, preparedZkClient);
                        PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> preparedPublisher = preparePublisher(currentConfig)) {
            lock.writeLock().lock();
            try {
                // Attempt to activate the limiter.
                activate(preparedZkClient, preparedQueryLogicCache, preparedQueryCountsCache, preparedPublisher);
            } finally {
                lock.writeLock().unlock();
            }
        } finally {
            limitConfigPublisherManager.shutdownRetired();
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
            // Fetch the refreshed configuration. Connect a new Zookeeper client, create the Zookeeper caches, and set up a new limit configuration publisher if
            // the refreshed configuration needs them, before obtaining the write lock. This will reduce the amount of time we are holding the write lock.
            QueryLimiterImplConfiguration refreshedConfig = applicationContext.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class);
            try (PreparedResource<CuratorFramework> preparedZkClient = prepareZkClient(refreshedConfig);
                            PreparedResource<QueryLogicCache> preparedQueryLogicCache = prepareQueryLogicCache(refreshedConfig, preparedZkClient);
                            PreparedResource<QueryCountsCache> preparedQueryCountsCache = prepareQueryCountsCache(refreshedConfig, preparedZkClient);
                            PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> preparedPublisher = preparePublisher(refreshedConfig)) {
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
                        activate(preparedZkClient, preparedQueryLogicCache, preparedQueryCountsCache, preparedPublisher);
                    } else {
                        log.debug("Limiter is in a closed state, nothing to do");
                    }
                } finally {
                    lock.writeLock().unlock();
                }
            } finally {
                limitConfigPublisherManager.shutdownRetired();
            }
        }
    }

    /**
     * Attempt to activate this {@link QueryLimiterImpl} instance.
     *
     * @param preparedZkClient
     *            a Zookeeper client connected before obtaining the write lock, to be used if a new Zookeeper client is needed. May be null.
     * @param preparedQueryLogicCache
     *            a query logic cache created before obtaining the write lock, to be used if a new query logic cache is needed. May be null.
     * @param preparedQueryCountsCache
     *            a query counts cache created before obtaining the write lock, to be used if a new query counts cache is needed. May be null.
     * @param preparedPublisher
     *            a limit configuration publisher set up before obtaining the write lock, to be used if a new publisher is needed. May be null.
     */
    private void activate(PreparedResource<CuratorFramework> preparedZkClient, PreparedResource<QueryLogicCache> preparedQueryLogicCache,
                    PreparedResource<QueryCountsCache> preparedQueryCountsCache,
                    PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> preparedPublisher) {
        lock.writeLock().lock();
        try {
            log.debug("Activating limiter with configuration {}", this.config);

            checkNotNull(this.config, "Limiter configuration cannot be null");
            checkNotNull(this.config.getMode(), "Limiter mode cannot be null");

            // Do nothing if the query limiter mode is DISABLED. All methods will effectively become no-ops.
            if (config.getMode() == QueryLimiterMode.DISABLED) {
                log.debug("Limiter mode is {}, deactivating limiter", config.getMode());
                deactivate(State.READY);
                limitConfigPublisherManager.retire();
                closeZookeeperResources();
            } else {
                log.debug("Limiter mode is {}, activating limiter", config.getMode());
                // Otherwise, initialize the underlying resources.
                initLimitConfigPublisher(preparedPublisher);
                initLimitProvider();
                initZkClient(preparedZkClient);
                initHeartbeatCache();
                initQueryLogicCache(preparedQueryLogicCache);
                initQueryCountsCache(preparedQueryCountsCache);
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
     * Initialize the limit configuration publisher if one is configured, and listen for updates from it. If the publisher configuration changed, the current
     * publisher is retired first, so that a failure to set up the new publisher leaves no publisher behind. If no publisher is configured, creation of the
     * publisher is skipped. If setting up the publisher fails while heartbeats are tracked, the error is logged and activation continues without a publisher,
     * so that the tracked queries remain subject to limits. Otherwise, the error is thrown.
     *
     * @param preparedPublisher
     *            a publisher set up before obtaining the write lock, or the error that occurred while setting it up. May be null, in which case a new publisher
     *            is set up while holding the write lock.
     */
    private void initLimitConfigPublisher(PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> preparedPublisher) {
        lock.writeLock().lock();
        try {
            limitConfigPublisherManager.update(this.config.getLimitConfigPublisherConfiguration(), preparedPublisher, this::applyPublishedLimits);
        } catch (Exception e) {
            // Heartbeats can only be added to the cache via methods guarded by the read lock, so the cache's status cannot change while the write lock is held.
            if (this.heartbeatCache != null && !this.heartbeatCache.isEmpty()) {
                log.error("Failed to initialize limit configuration publisher, continuing activation without it since heartbeats are currently tracked", e);
                return;
            }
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
     * since setting up a publisher waits for Zookeeper. Any error that occurs is captured within the result rather than thrown, so that it is reported by
     * {@link #initLimitConfigPublisher(PreparedResource)}. The caller must close the result after activation. If the current publisher has the same namespace,
     * it is retired and shut down first, since the new publisher cannot acquire the namespace lock while the current publisher holds it.
     *
     * @param config
     *            the configuration that will be activated
     * @return the prepared publisher, or null if a new publisher is not needed
     */
    private PreparedResource<ZkPojoPublisherImpl<QueryLimitConfiguration>> preparePublisher(QueryLimiterImplConfiguration config) {
        ZkPojoPublisherConfiguration publisherConfig;
        boolean blockedByCurrent;
        lock.readLock().lock();
        try {
            // A new publisher is not needed if the limiter will be disabled, or activation will fail before needing it, or none is configured, or the current
            // publisher has the same configuration.
            if (config == null || config.getMode() == null || config.getMode() == QueryLimiterMode.DISABLED
                            || config.getLimitConfigPublisherConfiguration() == null) {
                return null;
            }
            publisherConfig = config.getLimitConfigPublisherConfiguration();
            if (limitConfigPublisherManager.isCurrent(publisherConfig)) {
                return null;
            }
            blockedByCurrent = limitConfigPublisherManager.isBlockedByCurrent(publisherConfig);
        } finally {
            lock.readLock().unlock();
        }

        // The new publisher cannot acquire the lock on its namespace while the current publisher with the same namespace holds it. Retire the current
        // publisher, and shut it down after releasing the write lock. Updates published until the new publisher is activated are not received.
        if (blockedByCurrent) {
            lock.writeLock().lock();
            try {
                // Check again, since the current publisher may have changed since the read lock was released.
                if (limitConfigPublisherManager.isBlockedByCurrent(publisherConfig)) {
                    log.debug("Limit configuration publisher namespace is unchanged, shutting down the current publisher before setting up its replacement");
                    limitConfigPublisherManager.retire();
                }
            } finally {
                lock.writeLock().unlock();
            }
            limitConfigPublisherManager.shutdownRetired();
        }

        return limitConfigPublisherManager.prepare(publisherConfig);
    }

    /**
     * Accept a new {@link QueryLimitConfiguration} from the limit configuration publisher and apply the updated limits to this limiter. Throws a
     * {@link ConfigurationUpdateException} if the update cannot be applied, so that the publisher records the failure in its publish attempt. This occurs if:
     * <ul>
     * <li>The new configuration is null or invalid.</li>
     * <li>The limiter is not in the state {@link State#READY} or {@link State#FAILED}.</li>
     * <li>The limiter configuration is null.</li>
     * <li>The limiter mode is {@link QueryLimiterMode#DISABLED}</li>
     * <li>The limiter fails to re-activate after applying the new configuration.</li>
     * </ul>
     * Applying an update to a {@link State#FAILED} limiter re-attempts its activation, even if the new configuration is identical to the current configuration.
     *
     * @param newConfig
     *            the new query limit configuration
     */
    private void applyPublishedLimits(QueryLimitConfiguration newConfig) {
        // A failed limiter may need a new Zookeeper client and Zookeeper caches to recover. If so, create them before obtaining the write lock.
        QueryLimiterImplConfiguration recoveryConfig = (newConfig != null && getState() == State.FAILED) ? withLimits(newConfig) : null;
        try (PreparedResource<CuratorFramework> preparedZkClient = prepareZkClient(recoveryConfig);
                        PreparedResource<QueryLogicCache> preparedQueryLogicCache = prepareQueryLogicCache(recoveryConfig, preparedZkClient);
                        PreparedResource<QueryCountsCache> preparedQueryCountsCache = prepareQueryCountsCache(recoveryConfig, preparedZkClient)) {
            lock.writeLock().lock();
            try {
                log.debug("Received query limit configuration update from publisher: {}", newConfig);

                // The publisher will log any exception thrown below and record it as part of the publish attempt.
                if (newConfig == null) {
                    throw rejectUpdate("New query limit configuration is null, cannot apply query limit update");
                }
                State currentState = getState();
                if (currentState != State.READY && currentState != State.FAILED) {
                    // Do not apply an update to a limiter that is not ready or failed. An update may allow a failed limiter to recover.
                    throw rejectUpdate("Query limiter has state " + currentState + ", cannot apply query limit update to limiter that is not in state "
                                    + State.READY + " or " + State.FAILED);
                }
                if (this.config == null) {
                    // Do not apply an update to a limiter without a configuration.
                    throw rejectUpdate("Limiter configuration is null, cannot apply query limit update");
                }
                if (this.config.getMode() == QueryLimiterMode.DISABLED) {
                    // Do not apply an update to a limiter that is disabled.
                    throw rejectUpdate("Query limiter mode is " + QueryLimiterMode.DISABLED + ", cannot apply query limit update");
                }

                // Make a deep copy to be safe from external modifications, e.g. by other listeners supplied the same instance. Use the copy for all checks
                // below, since copying normalizes the configuration (e.g. null lists become empty) in the same way as the currently applied configuration.
                QueryLimitConfiguration newConfigCopy = newConfig.deepCopy();
                try {
                    // If the limiter is ready and the new limits are identical to the old limits, there's nothing to do. If the limiter failed, re-attempt
                    // activation even with identical limits, since it may have failed for a reason other than the limits, e.g. a Zookeeper outage.
                    if (currentState == State.READY && newConfigCopy.equals(config.getLimitConfiguration())) {
                        log.debug("New query limit configuration is identical to old configuration, nothing to do");
                        return;
                    }
                    // Verify we can create a limit provider from the given configuration. The of() method will throw an exception if it is invalid.
                    LimitProvider.of(newConfigCopy);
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
                    activate(preparedZkClient, preparedQueryLogicCache, preparedQueryCountsCache, null);
                } catch (Exception e) {
                    // If an error occurs, it will be for a reason other than the new query limit configuration, e.g. an invalid Zookeeper client config.
                    log.error("Failed to re-activate query limiter after query limit config update");
                    throw new ConfigurationUpdateException("Failed to re-activate query limiter after query limit config update", e);
                }
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    /**
     * Log and return an exception rejecting a published query limit configuration update.
     *
     * @param message
     *            the reason the update was rejected
     * @return the exception to throw
     */
    private ConfigurationUpdateException rejectUpdate(String message) {
        log.warn(message);
        return new ConfigurationUpdateException(message);
    }

    /**
     * Initialize the limit provider.
     */
    private void initLimitProvider() {
        lock.writeLock().lock();
        try {
            log.debug("Creating limit providers from query limit configuration {}", this.config.getLimitConfiguration());
            // Stop the current limit provider from listening for query logic updates before replacing it.
            closeLimitProvider();
            this.limitProvider = LimitProvider.of(this.config.getLimitConfiguration());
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
    private void initZkClient(PreparedResource<CuratorFramework> preparedZkClient) {
        lock.writeLock().lock();
        try {
            // Initialize the Zookeeper client only if it hasn't been initialized yet.
            if (this.zkClient == null) {
                if (preparedZkClient != null) {
                    // Use the client connected before obtaining the write lock, or throw the error that occurred while connecting it.
                    this.zkClient = preparedZkClient.take();
                } else {
                    // A client was not connected before obtaining the write lock, e.g. because another thread closed the Zookeeper client in the meantime.
                    log.debug("No Zookeeper client was prepared, connecting while holding the write lock");
                    this.zkClient = createZkClient(this.config);
                }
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
     * the write lock, so that other threads are not blocked while waiting for Zookeeper. Any error that occurs is captured within the result rather than
     * thrown, so that it is reported by {@link #initZkClient(PreparedResource)} at the same point of activation as it would be otherwise. The caller must close
     * the result after activation.
     *
     * @param config
     *            the configuration that will be activated
     * @return the prepared client, or null if a new client is not needed
     */
    private PreparedResource<CuratorFramework> prepareZkClient(QueryLimiterImplConfiguration config) {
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
            LimitProvider.of(config.getLimitConfiguration());
        } catch (Exception e) {
            log.debug("Query limit configuration is invalid, skipping creation of Zookeeper client", e);
            return null;
        }

        return PreparedResource.of(null, () -> createZkClient(config), client -> {
            log.debug("Closing unused prepared Zookeeper client");
            try {
                client.close();
            } catch (Exception e) {
                log.error("Error closing unused prepared Zookeeper client", e);
            }
        });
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
     * Initialize the query logic cache.
     *
     * @param preparedQueryLogicCache
     *            a query logic cache created before obtaining the write lock, or the error that occurred while creating it. It is used only if it was created
     *            with the current Zookeeper client. May be null, in which case a new cache is created while holding the write lock.
     */
    private void initQueryLogicCache(PreparedResource<QueryLogicCache> preparedQueryLogicCache) {
        lock.writeLock().lock();
        try {
            // The query logics cache instance can be reused between configuration updates.
            if (this.queryLogicCache == null) {
                try {
                    if (preparedQueryLogicCache != null && preparedQueryLogicCache.isFor(this.zkClient)) {
                        // Use the cache created before obtaining the write lock, or throw the error that occurred while creating it.
                        this.queryLogicCache = preparedQueryLogicCache.take();
                    } else {
                        // A cache was not created before obtaining the write lock, or it was created with a Zookeeper client that has since been replaced.
                        log.debug("No query logic cache was prepared for the current Zookeeper client, creating it while holding the write lock");
                        this.queryLogicCache = createQueryLogicCache(this.zkClient, this.config);
                    }
                } catch (Exception e) {
                    log.error("Failed to initialize query logic cache", e);
                    throw new QueryLimitException("Failed to initialize query logic cache", e);
                }
            } else {
                log.debug("Query logic cache already exists, skipping initialization");
            }

            // Make the limit provider listen for updates to distinct query logics from the query logics cache. This must be done for every new limit provider,
            // including when the query logic cache is reused.
            this.limitProvider.listenForQueryLogicUpdates(queryLogicCache);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Initialize the query counts cache.
     *
     * @param preparedQueryCountsCache
     *            a query counts cache created before obtaining the write lock, or the error that occurred while creating it. It is used only if it was created
     *            with the current Zookeeper client. May be null, in which case a new cache is created while holding the write lock.
     */
    private void initQueryCountsCache(PreparedResource<QueryCountsCache> preparedQueryCountsCache) {
        lock.writeLock().lock();
        try {
            // The query counts cache instance can be reused between configuration updates.
            if (this.queryCountsCache == null) {
                try {
                    if (preparedQueryCountsCache != null && preparedQueryCountsCache.isFor(this.zkClient)) {
                        // Use the cache created before obtaining the write lock, or throw the error that occurred while creating it.
                        this.queryCountsCache = preparedQueryCountsCache.take();
                        // The prepared cache was created with a system limit provider built from the same limits. Replace it with the current limit provider's,
                        // so that the cache uses the same instance as the rest of the limiter.
                        this.queryCountsCache.setSystemLimitProvider(this.limitProvider.getSystemLimitProvider());
                    } else {
                        // A cache was not created before obtaining the write lock, or it was created with a Zookeeper client that has since been replaced.
                        log.debug("No query counts cache was prepared for the current Zookeeper client, creating it while holding the write lock");
                        this.queryCountsCache = createQueryCountsCache(this.zkClient, this.limitProvider.getSystemLimitProvider(), this.config);
                    }
                } catch (Exception e) {
                    log.error("Failed to initialize query counts cache", e);
                    throw new QueryLimitException("Failed to initialize query counts cache", e);
                }
            } else {
                // If the query counts cache already exists, we need to update the system limit provider. This will trigger a rebuild of the internal map of
                // user query counts that may be impacted by changes to systems that count against user limits.
                if (log.isDebugEnabled()) {
                    log.debug("Query counts cache already exists. Updating system limits and rebuilding cache.");
                }
                this.queryCountsCache.setSystemLimitProvider(this.limitProvider.getSystemLimitProvider());
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * If activation with the given configuration will need a new query logic cache, create one and wait for it to reach a healthy state. This must be called
     * without holding the write lock, so that other threads are not blocked while waiting for the cache. Any error that occurs is captured within the result
     * rather than thrown, so that it is reported by {@link #initQueryLogicCache(PreparedResource)}. The caller must close the result after activation, and
     * before closing the given prepared Zookeeper client.
     *
     * @param config
     *            the configuration that will be activated
     * @param preparedZkClient
     *            the Zookeeper client prepared for the same activation, used if no Zookeeper client exists yet. May be null.
     * @return the prepared cache, or null if a new cache is not needed or no Zookeeper client is available to create it with
     */
    private PreparedResource<QueryLogicCache> prepareQueryLogicCache(QueryLimiterImplConfiguration config,
                    PreparedResource<CuratorFramework> preparedZkClient) {
        CuratorFramework client;
        lock.readLock().lock();
        try {
            if (this.queryLogicCache != null) {
                return null;
            }
            client = getClientForPreparedCache(config, preparedZkClient);
        } finally {
            lock.readLock().unlock();
        }
        if (client == null || !hasValidLimits(config)) {
            return null;
        }
        return PreparedResource.of(client, () -> createQueryLogicCache(client, config), cache -> closeUnusedCache(cache, "query logic cache"));
    }

    /**
     * If activation with the given configuration will need a new query counts cache, create one and wait for it to reach a healthy state. This must be called
     * without holding the write lock, so that other threads are not blocked while waiting for the cache. Any error that occurs is captured within the result
     * rather than thrown, so that it is reported by {@link #initQueryCountsCache(PreparedResource)}. The caller must close the result after activation, and
     * before closing the given prepared Zookeeper client.
     *
     * @param config
     *            the configuration that will be activated
     * @param preparedZkClient
     *            the Zookeeper client prepared for the same activation, used if no Zookeeper client exists yet. May be null.
     * @return the prepared cache, or null if a new cache is not needed or no Zookeeper client is available to create it with
     */
    private PreparedResource<QueryCountsCache> prepareQueryCountsCache(QueryLimiterImplConfiguration config,
                    PreparedResource<CuratorFramework> preparedZkClient) {
        CuratorFramework client;
        lock.readLock().lock();
        try {
            if (this.queryCountsCache != null) {
                return null;
            }
            client = getClientForPreparedCache(config, preparedZkClient);
        } finally {
            lock.readLock().unlock();
        }
        if (client == null || !hasValidLimits(config)) {
            return null;
        }
        // The cache needs a system limit provider to count queries. Activation will replace it with the system limit provider built from the same limits.
        return PreparedResource.of(client,
                        () -> createQueryCountsCache(client, LimitProvider.of(config.getLimitConfiguration()).getSystemLimitProvider(), config),
                        cache -> closeUnusedCache(cache, "query counts cache"));
    }

    /**
     * Return the Zookeeper client to create a prepared cache with: the current client if one exists, otherwise the client prepared for the same activation.
     * Must be called while holding the read lock.
     *
     * @param config
     *            the configuration that will be activated
     * @param preparedZkClient
     *            the Zookeeper client prepared for the same activation. May be null.
     * @return the client, or null if the limiter will be disabled, activation will fail before needing a cache, or no client is available
     */
    private CuratorFramework getClientForPreparedCache(QueryLimiterImplConfiguration config, PreparedResource<CuratorFramework> preparedZkClient) {
        if (config == null || config.getMode() == null || config.getMode() == QueryLimiterMode.DISABLED) {
            return null;
        }
        if (this.zkClient != null) {
            return this.zkClient;
        }
        return preparedZkClient == null ? null : preparedZkClient.peek();
    }

    /**
     * Return whether a limit provider can be created from the given configuration's limits. Activation fails before needing any Zookeeper resources if not.
     *
     * @param config
     *            the configuration
     * @return true if the limits are valid, or false otherwise
     */
    private boolean hasValidLimits(QueryLimiterImplConfiguration config) {
        try {
            LimitProvider.of(config.getLimitConfiguration());
            return true;
        } catch (Exception e) {
            log.debug("Query limit configuration is invalid, skipping creation of Zookeeper caches", e);
            return false;
        }
    }

    /**
     * Create a query logic cache, and wait for it to reach a healthy state.
     *
     * @param client
     *            the Zookeeper client
     * @param config
     *            the configuration with the timeout to wait for
     * @return the healthy cache
     * @throws Exception
     *             if the cache cannot be created, or it does not reach a healthy state within the timeout, in which case it is closed
     */
    private QueryLogicCache createQueryLogicCache(CuratorFramework client, QueryLimiterImplConfiguration config) throws Exception {
        log.debug("Creating query logic cache and waiting for it to reach healthy state with a timeout of {} {}", config.getQueryLogicCacheTimeout(),
                        config.getQueryLogicCacheTimeoutUnit());
        QueryLogicCache cache = new QueryLogicCache(client);
        awaitHealthy(cache, "query logic cache", config.getQueryLogicCacheTimeout(), config.getQueryLogicCacheTimeoutUnit());
        return cache;
    }

    /**
     * Create a query counts cache, and wait for it to reach a healthy state.
     *
     * @param client
     *            the Zookeeper client
     * @param systemLimitProvider
     *            the system limit provider
     * @param config
     *            the configuration with the timeout to wait for
     * @return the healthy cache
     * @throws Exception
     *             if the cache cannot be created, or it does not reach a healthy state within the timeout, in which case it is closed
     */
    private QueryCountsCache createQueryCountsCache(CuratorFramework client, SystemLimitProvider systemLimitProvider, QueryLimiterImplConfiguration config)
                    throws Exception {
        log.debug("Creating query counts cache and waiting for it to reach healthy state with a timeout of {} {}", config.getQueryCountsCacheTimeout(),
                        config.getQueryCountsCacheTimeoutUnit());
        QueryCountsCache cache = new QueryCountsCache(client, systemLimitProvider);
        awaitHealthy(cache, "query counts cache", config.getQueryCountsCacheTimeout(), config.getQueryCountsCacheTimeoutUnit());
        return cache;
    }

    /**
     * Wait for the given cache to reach a healthy state, closing it if it does not.
     *
     * @param cache
     *            the cache
     * @param name
     *            the name of the cache, for the error message
     * @param timeout
     *            the timeout
     * @param timeoutUnit
     *            the timeout unit
     * @throws Exception
     *             if the cache does not reach a healthy state within the timeout, or the wait fails
     */
    private void awaitHealthy(ZkMaterializedView cache, String name, long timeout, TimeUnit timeoutUnit) throws Exception {
        try {
            if (!ThreadUtils.blockUntil(timeout, timeoutUnit, 100, TimeUnit.MILLISECONDS, cache::isHealthy)) {
                throw new TimeoutException("Timed out waiting for " + name + " to reach healthy state within " + timeout + " " + timeoutUnit);
            }
        } catch (Exception e) {
            closeUnusedCache(cache, name);
            throw e;
        }
    }

    /**
     * Close a cache that will not be used.
     *
     * @param cache
     *            the cache
     * @param name
     *            the name of the cache, for logging
     */
    private void closeUnusedCache(ZkMaterializedView cache, String name) {
        log.debug("Closing unused {}", name);
        try {
            cache.close();
        } catch (Exception e) {
            log.error("Error closing unused {}", name, e);
        }
    }

    /**
     * Return whether the given query logic is present in the current query logic cache. Must be called while holding the read or write lock.
     *
     * @param queryLogic
     *            the query logic
     * @return true if a query logic cache exists and contains the query logic, or false otherwise
     */
    private boolean isQueryLogicTracked(String queryLogic) {
        QueryLogicCache cache = this.queryLogicCache;
        return cache != null && cache.contains(queryLogic);
    }

    /**
     * Initialize the active query tracker. This should only be done in conjunction with initializing the Zookeeper client.
     */
    private void initActiveQueryTracker() {
        lock.writeLock().lock();
        try {
            if (activeQueryTracker == null) {
                log.debug("Creating active query tracker");
                // Consult the limiter's current query logic cache on each call, rather than the one present now, so that the tracker cannot use a closed or
                // replaced cache. The tracker is only called while holding the read lock, which orders the read after any write of the field.
                this.activeQueryTracker = new ActiveQueryTracker(this.zkClient, this::isQueryLogicTracked, config.getNodeCreationTimeout(),
                                config.getNodeCreationTimeoutUnit());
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
            closeLimitProvider();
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
            limitConfigPublisherManager.retire();
            closeZookeeperResources();
        } finally {
            lock.writeLock().unlock();
        }
        limitConfigPublisherManager.shutdownRetired();
    }

    /**
     * Close the limit provider. The limit provider will stop listening for query logic updates from the query logic cache.
     */
    private void closeLimitProvider() {
        if (this.limitProvider != null && this.queryLogicCache != null) {
            this.limitProvider.stopListeningForQueryLogicUpdates(queryLogicCache);
        }
        this.limitProvider = null;
    }

    /**
     * Close tracking resources that depend on a connection to Zookeeper, stopping heartbeats before closing the Zookeeper client. The Zookeeper client will be
     * closed after closing all other dependent resources.
     */
    private void closeZookeeperResources() {
        lock.writeLock().lock();
        try {
            log.debug("Closing Zookeeper-dependent resources");

            closeQueryLogicCache();
            closeQueryCountsCache();
            closeHeartbeatCache();

            // Nullify the active query tracker.
            this.activeQueryTracker = null;

            // Close the Zookeeper client.
            closeZkClient();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Close the query heartbeat cache.
     */
    private void closeHeartbeatCache() {
        lock.writeLock().lock();
        try {
            // Shut down the heartbeat cache, and stop all heartbeats.
            log.debug("Closing heartbeat cache");
            if (this.heartbeatCache != null) {
                try {
                    // Ensure heartbeats in the cache are stopped after they're removed. Pass in the client used to create the heartbeats in order to be able to
                    // check the connection status while stopping heartbeats.
                    this.heartbeatCache.close(this.zkClient);
                } catch (Exception e) {
                    log.error("Error when shutting down heartbeat cache", e);
                } finally {
                    this.heartbeatCache = null;
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Close the query logic cache.
     */
    private void closeQueryLogicCache() {
        lock.writeLock().lock();
        try {
            log.debug("Closing query logic cache");
            if (this.queryLogicCache != null) {
                try {
                    this.queryLogicCache.close();
                } catch (Exception e) {
                    log.error("Error when shutting down query logic cache", e);
                } finally {
                    this.queryLogicCache = null;
                }
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Close the query counts cache.
     */
    private void closeQueryCountsCache() {
        lock.writeLock().lock();
        try {
            log.debug("Closing query counts cache");
            if (this.queryCountsCache != null) {
                try {
                    this.queryCountsCache.close();
                } catch (Exception e) {
                    log.error("Error when shutting down query counts cache", e);
                } finally {
                    this.queryCountsCache = null;
                }
            }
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
                    this.zkClient.close();
                } catch (Exception e) {
                    log.error("Error closing Zookeeper client", e);
                } finally {
                    this.zkClient = null;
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
                // Fail open rather than blocking on if we are not connected or the query counts cache is not healthy.
                if (!queryCountsCache.isHealthy()) {
                    log.debug("Query counts cache is not healthy, limits will not be checked for userDn: {}, system: {}, " + "queryLogic: {}", userDn, system,
                                    queryLogic);
                    return QueryLimiterResponse.hasNotMetLimit();
                }
                LimitChecker checker = new LimitChecker(limitProvider, queryCountsCache, userDn, system, queryLogic);
                checker.checkLimits();
                if (checker.metLimit()) {
                    return QueryLimiterResponse.metLimit(checker.getMessage());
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
                if (!ZkUtils.isConnected(this.zkClient)) {
                    log.debug("Not connected to Zookeeper, query {} will not be marked active", queryId);
                    return;
                }
                QueryHeartbeat heartbeat;

                // Get a lock mapped to the query ID. This will prevent write clashes across same EJB Container ecosystem, but not across distributed systems.
                // Due to the nature of UUID, the chances for UUID collisions after generating a new id is vanishingly small. However, if a situation arises
                // where it is necessary to lock access to the same query ID across all distributed systems, a different approach will be needed.
                Lock queryIdLock = stripedLocks.get(queryId);
                queryIdLock.lock();
                try {
                    heartbeat = activeQueryTracker.trackQuery(queryId, userDn, system, queryLogic);
                } finally {
                    queryIdLock.unlock();
                }

                // Reflect the query in the local caches immediately, so that limit checks made by this server count it without waiting for Zookeeper events.
                // This will help in scenarios where the server is getting hammered with queries. This must be done before the heartbeat is stored in the
                // cache below: once stored, the query can be marked inactive by another thread, which must find it counted so that it stops counting it.
                queryLogicCache.applyLocalCreate(queryLogic);
                queryCountsCache.applyLocalCreate(queryId, userDn, system, queryLogic);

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
                    } finally {
                        // Stop counting the query on this server. Its node's delete event will confirm the removal.
                        queryCountsCache.applyLocalDelete(queryId);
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
                Set<String> removedQueryIds = heartbeatCache.stopAndRemove(normalizedQueryIds);
                // Stop counting the queries tracked by this server in the local cache immediately, so that limit checks made by this server do not wait for
                // Zookeeper events.
                removedQueryIds.forEach(queryCountsCache::applyLocalDelete);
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
                // If the query was tracked by this server, stop counting it in the local cache immediately, so that limit checks made by this server do not
                // wait for Zookeeper events.
                if (heartbeatCache.stopAndRemove(queryId)) {
                    queryCountsCache.applyLocalDelete(queryId);
                }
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
}
