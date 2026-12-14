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
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.function.Consumer;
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

import datawave.configuration.RefreshLifecycle;
import datawave.configuration.spring.SpringBean;
import datawave.core.common.zookeeper.CloseableListener;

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
         * The query limiter is refreshing internal configurations due to a triggered Spring CDI refresh.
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

    @SpringBean(name = "queryLimitConfigPublisher")
    @Inject
    @SuppressWarnings("CdiInjectionPointsInspection")
    private QueryLimitConfigPublisher queryLimitConfigPublisher;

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
        lock.writeLock().lock();
        try {
            log.debug("Setting up limiter");

            // Attempt to activate the limiter.
            activate();
        } finally {
            lock.writeLock().unlock();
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
            lock.writeLock().lock();
            log.debug("Spring CDI refresh triggered");
            try {
                if (getState() != State.CLOSED) {
                    log.debug("Refreshing configuration and query limit config publisher, Zookeeper-dependent resources will not be affected");
                    // Put the limiter in an UPDATING state.
                    setState(State.UPDATING);
                    // Close the limit update listener so that we recreate it after activating the listener.
                    closeLimitUpdateListener();
                    // Update the beans.
                    setConfiguration(applicationContext.getBean("queryLimiterConfig", QueryLimiterImplConfiguration.class));
                    this.queryLimitConfigPublisher = applicationContext.getBean("queryLimitConfigPublisher", QueryLimitConfigPublisher.class);
                    // Reactivate the limiter to recreate the limit provider and limit config update listener.
                    activate();
                } else {
                    log.debug("Limiter is in a closed state, nothing to do");
                }
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    /**
     * Attempt to activate this {@link QueryLimiterImpl} instance.
     */
    private void activate() {
        lock.writeLock().lock();
        try {
            log.debug("Activating limiter with configuration {}", this.config);

            checkNotNull(this.config, "Limiter configuration cannot be null");
            checkNotNull(this.config.getMode(), "Limiter mode cannot be null");

            // Do nothing if the query limiter mode is DISABLED. All methods will effectively become no-ops.
            if (config.getMode() == QueryLimiterMode.DISABLED) {
                log.debug("Limiter mode is {}, deactivating limiter", config.getMode());
                deactivate(State.READY);
                closeZookeeperResources();
            } else {
                log.debug("Limiter mode is {}, activating limiter", config.getMode());
                // Otherwise, initialize the underlying resources.
                listenForLimitUpdates();
                initLimitProvider();
                initZkClient();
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
     * Listen for updates to the {@link QueryLimitConfiguration} from {@link #queryLimitConfigPublisher}.
     */
    private void listenForLimitUpdates() {
        lock.writeLock().lock();
        try {
            // Do not recreate the listener if it already exists. This only needs to be recreated when a new publisher is injected via a CDI refresh.
            if (this.limitUpdateListener == null) {
                if (this.queryLimitConfigPublisher != null) {
                    log.debug("Creating listener for query limit configuration updates");
                    Consumer<QueryLimitConfiguration> updateConsumer = createLimitUpdateConsumer();
                    this.limitUpdateListener = this.queryLimitConfigPublisher.createListener(updateConsumer);
                } else {
                    log.debug("Query limit configuration publisher is null, unable to listen for query limit configuration updates");
                }
            } else {
                log.debug("Already listening for query limit configuration updates, skipping initialization");
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Create a {@link Consumer} that will accept a new {@link QueryLimitConfiguration} and apply the updated limits to this limiter.
     *
     * @return the new consumer
     */
    private Consumer<QueryLimitConfiguration> createLimitUpdateConsumer() {
        return newConfig -> {
            lock.writeLock().lock();
            try {
                log.debug("Received query limit configuration update from publisher: {}", newConfig);

                if (newConfig == null) {
                    log.warn("New query limit configuration is null, cannot apply query limit update");
                    // Do not apply an update to a limiter that is not ready.
                } else if (getState() != State.READY) {
                    log.warn("Query limiter has state {}, cannot apply query limit update to limiter that is not in state {}", getState(), State.READY);
                    // Do not apply an update to a limiter that is disabled.
                } else if (this.config.getMode() == QueryLimiterMode.DISABLED) {
                    log.warn("Query limiter mode is {}, cannot apply query limit update", QueryLimiterMode.DISABLED);
                } else {
                    try {
                        // If the new limits are identical to the old limits, there's nothing to do.
                        if (newConfig.equals(config.getLimitConfiguration())) {
                            log.warn("New query limit configuration is identical to old configuration, nothing to do");
                            return;
                        }
                        // Verify we can create a limit provider from the given configuration. The constructor will throw an exception if it is invalid.
                        new LimitProvider(newConfig);
                    } catch (Exception e) {
                        log.warn("Cannot apply update for an invalid query limit configuration", e);
                        return;
                    }
                    try {
                        log.debug("Applying query limit update and re-activating");
                        // Put the limiter in an UPDATING state.
                        setState(State.UPDATING);
                        // At this point we know we were given a valid query limit configuration. Update the query limiter config.
                        this.config.setLimitConfiguration(newConfig);
                        // Re-activate the query limiter to reinitialize the limit provider from the new limit config. If activation failed before due to an
                        // invalid query limit config, this will ensure resources like the zookeeper client and heartbeat cache are initialized.
                        activate();
                    } catch (Exception e) {
                        // If an error occurs, it will be for a reason other than the new query limit configuration, e.g. an invalid Zookeeper client config.
                        log.error("Failed to re-activate query limiter after query limit config update", e);
                    }
                }
            } finally {
                lock.writeLock().unlock();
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
     */
    private void initZkClient() {
        lock.writeLock().lock();
        try {
            // Initialize the Zookeeper client only if it hasn't been initialized yet.
            if (this.zkClient == null) {
                log.debug("Creating Zookeeper client with namespace {} and client connect timeout of {} {} using client builder {}",
                                QueryLimiterUtils.ZOOKEEPER_NAMESPACE, this.config.getZkClientConnectTimeout(), this.config.getZkClientConnectTimeoutUnit(),
                                this.config.getZkClientBuilder());

                checkNotNull(this.config.getZkClientBuilder(), "Zookeeper client builder cannot be null");
                checkArgument(this.config.getZkClientConnectTimeout() > 0, "Zookeeper client connect timeout must be greater than 0");
                checkNotNull(this.config.getZkClientConnectTimeoutUnit(), "Zookeeper client connect timeout unit cannot be null");

                // @formatter:off
                this.zkClient = this.config.getZkClientBuilder()
                                .duplicate()
                                .setNamespace(QueryLimiterUtils.ZOOKEEPER_NAMESPACE)
                                .buildAndStart(this.config.getZkClientConnectTimeout(), this.config.getZkClientConnectTimeoutUnit());
                // @formatter:on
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
            closeLimitUpdateListener();
            closeZookeeperResources();
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Close the listener for updates to the query limit configuration, and remove it from the query limit config publisher.
     */
    private void closeLimitUpdateListener() {
        // Clean up the limit update listener.
        log.debug("Closing limit update listener.");
        if (this.limitUpdateListener != null) {
            try {
                log.info("Calling close on update listener");
                this.limitUpdateListener.close();
            } catch (Exception e) {
                log.warn("Error when closing limit config update listener");
            }
            if (this.queryLimitConfigPublisher != null) {
                try {
                    this.queryLimitConfigPublisher.removeListener(this.limitUpdateListener);
                } catch (Exception e) {
                    log.warn("Error when removing listener from limit config update publisher");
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
                    // Ensure heartbeats in the cache are stopped after they're removed.
                    this.heartbeatCache.close(true);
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
                heartbeatCache.put(heartbeat);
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
            log.error("Error while marking query {} inactive", queryId);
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
