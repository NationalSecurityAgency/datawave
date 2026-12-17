package datawave.webservice.query.limit;

import java.util.Collection;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.apache.curator.framework.CuratorFramework;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Preconditions;

import datawave.concurrent.ThreadUtils;
import datawave.core.common.zookeeper.ZkUtils;

/**
 * A cache for {@link QueryHeartbeat} of actively tracked queries.
 */
public class QueryHeartbeatCache {

    private static final Logger log = LoggerFactory.getLogger(QueryHeartbeatCache.class);

    /**
     * The default maximum number of seconds {@link #close(CuratorFramework)} waits for pending heartbeat stops to complete before interrupting them. The
     * limiter holds its write lock while closing this cache, so this bounds how long requests to the limiter may be blocked. Heartbeat nodes are ephemeral, so
     * any not deleted in time are removed by Zookeeper when the client's session ends.
     */
    private static final long DEFAULT_STOP_EXECUTOR_TIMEOUT_SECONDS = 10;

    private final Cache<String,QueryHeartbeat> cache = Caffeine.newBuilder().removalListener((key, value, cause) -> {
        if (cause.wasEvicted() && log.isTraceEnabled()) {
            log.trace("Evicted heartbeat for query {}", key);
        }
    }).build();

    /**
     * An executor that will periodically clean up the internal cache of any stopped heartbeats.
     */
    private final ScheduledExecutorService cleanupExecutor;

    /**
     * An executor that stops heartbeats removed from the cache. Stopping a heartbeat deletes its nodes from Zookeeper, which blocks until Zookeeper is
     * reachable. Doing this in the background ensures callers are not blocked while Zookeeper is unreachable.
     */
    private final ExecutorService stopExecutor;

    /**
     * Whether {@link #close(CuratorFramework)} has been called. Once closed, no new heartbeats may be added, since they would never be stopped.
     */
    private final AtomicBoolean closed = new AtomicBoolean(false);

    /**
     * The maximum time {@link #close(CuratorFramework)} waits for pending heartbeat stops to complete before interrupting them.
     */
    private final long stopExecutorTimeout;

    /**
     * The time unit for {@link #stopExecutorTimeout}.
     */
    private final TimeUnit stopExecutorTimeoutUnit;

    public QueryHeartbeatCache(long cleanupInterval, TimeUnit cleanupUnit) {
        this(cleanupInterval, cleanupUnit, DEFAULT_STOP_EXECUTOR_TIMEOUT_SECONDS, TimeUnit.SECONDS);
    }

    /**
     * Create a cache with a custom timeout for waiting on pending heartbeat stops when closing. This is intended for tests that would otherwise have to wait
     * out the default timeout of {@value #DEFAULT_STOP_EXECUTOR_TIMEOUT_SECONDS} seconds.
     *
     * @param cleanupInterval
     *            the interval at which stopped heartbeats are removed from the cache
     * @param cleanupUnit
     *            the cleanup interval unit
     * @param stopExecutorTimeout
     *            the maximum time to wait for pending heartbeat stops when closing
     * @param stopExecutorTimeoutUnit
     *            the stop executor timeout unit
     */
    QueryHeartbeatCache(long cleanupInterval, TimeUnit cleanupUnit, long stopExecutorTimeout, TimeUnit stopExecutorTimeoutUnit) {
        Preconditions.checkArgument(cleanupInterval > 0, "cleanup interval must be greater than 0");
        Preconditions.checkNotNull(cleanupUnit, "cleanup interval unit must not be null");
        Preconditions.checkArgument(stopExecutorTimeout > 0, "stop executor timeout must be greater than 0");
        Preconditions.checkNotNull(stopExecutorTimeoutUnit, "stop executor timeout unit must not be null");
        this.stopExecutorTimeout = stopExecutorTimeout;
        this.stopExecutorTimeoutUnit = stopExecutorTimeoutUnit;

        ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
        ExecutorService stopExecutor = Executors.newSingleThreadExecutor();
        try {
            log.debug("Initializing with periodic cleanup of stopped heartbeats every {} {}", cleanupInterval, cleanupUnit);
            executor.scheduleAtFixedRate(this::removeAllStoppedHeartbeats, cleanupInterval, cleanupInterval, cleanupUnit);
            this.cleanupExecutor = executor;
            this.stopExecutor = stopExecutor;
        } catch (Exception e) {
            log.error("Failed to initialize QueryHeartbeatCache", e);
            // If an error occurs, ensure the executors are closed.
            executor.shutdownNow();
            stopExecutor.shutdownNow();
            throw e;
        }
    }

    /**
     * Iterates through the entries of the cache and evicts all {@link QueryHeartbeat} instances that are stopped. This will be called on regular basis with the
     * cleanup interval that this {@link QueryHeartbeatCache} was configured with.
     */
    private void removeAllStoppedHeartbeats() {
        log.trace("Removing all stopped heartbeats");
        Set<String> queryIds = new HashSet<>();
        // Collect the query IDs of all heartbeats that are considered stopped.
        for (QueryHeartbeat heartbeat : cache.asMap().values()) {
            if (heartbeat.isStopped()) {
                queryIds.add(heartbeat.getQueryId());
            }
        }
        // Invalidate them.
        this.cache.invalidateAll(queryIds);
        log.trace("Removed stopped heartbeats {}", queryIds);
    }

    /**
     * Associate the given {@link QueryHeartbeat} with its query ID in the cache. A listener will be set in the heartbeat that will notify this cache when
     * {@link QueryHeartbeat#stop()} is called and automatically evict the heartbeat from the cache.
     *
     * @param heartbeat
     *            the heartbeat
     * @throws NullPointerException
     *             if heartbeat is null
     * @throws IllegalStateException
     *             if this {@link QueryHeartbeatCache} has been closed
     */
    public void put(QueryHeartbeat heartbeat) {
        Preconditions.checkNotNull(heartbeat, "heartbeat must not be null");
        Preconditions.checkState(!closed.get(), "QueryHeartbeatCache has been closed");
        log.trace("Adding heartbeat {}", heartbeat);
        // Add a listener to the heartbeat that will automatically trigger the heartbeat's eviction if it is ever stopped outside the cache's stop and
        // remove method.
        heartbeat.addListener(new HeartbeatStoppedListener(this));
        cache.put(heartbeat.getQueryId(), heartbeat);

        // If this cache was closed while the heartbeat was being added, close() may not have seen it. Remove and stop it so it is not left running.
        if (closed.get()) {
            cache.asMap().remove(heartbeat.getQueryId(), heartbeat);
            stopHeartbeatInBackground(heartbeat);
            throw new IllegalStateException("QueryHeartbeatCache has been closed");
        }
    }

    /**
     * Return the {@link QueryHeartbeat} associated with the given query ID, or null if there is no cached {@link QueryHeartbeat} with the query ID or this
     * {@link QueryHeartbeatCache} has been closed.
     *
     * @param queryId
     *            the query ID
     * @return the heartbeat, possibly null
     */
    public QueryHeartbeat get(String queryId) {
        return cache.getIfPresent(queryId);
    }

    /**
     * Return the set of query ID keys in the cache, or an empty set if this {@link QueryHeartbeatCache} has been closed. Modifications to the given set will
     * not be reflected in this {@link QueryHeartbeatCache}.
     *
     * @return the query IDs
     */
    public Set<String> getQueryIds() {
        return new HashSet<>(cache.asMap().keySet());
    }

    /**
     * Return whether this cache is empty of heartbeats.
     *
     * @return true if the cache is empty, or false otherwise.
     */
    public boolean isEmpty() {
        return cache.asMap().isEmpty();
    }

    /**
     * If any {@link QueryHeartbeat} values are stored in the cache for the given query IDs, remove them from the cache and stop them in the background via
     * {@link QueryHeartbeat#stopWithoutNotifyingListener()}. The heartbeats are removed from the cache before this method returns, but their nodes may still
     * exist in Zookeeper until they are stopped.
     *
     * @param queryIds
     *            the query IDs
     * @return the IDs of the queries that were present in, and removed from, the cache
     * @throws NullPointerException
     *             if queryIds is null
     */
    public Set<String> stopAndRemove(Collection<String> queryIds) {
        log.trace("Stopping heartbeats for {} queries", queryIds.size());
        Set<String> removed = new HashSet<>();
        if (!queryIds.isEmpty()) {
            ConcurrentMap<String,QueryHeartbeat> map = this.cache.asMap();
            for (String queryId : queryIds) {
                if (queryId != null) {
                    QueryHeartbeat heartbeat = map.remove(queryId);
                    if (heartbeat != null) {
                        removed.add(queryId);
                        stopHeartbeatInBackground(heartbeat);
                    }
                }
            }
        }
        return removed;
    }

    /**
     * If a {@link QueryHeartbeat} is stored in the cache for the given query ID, remove it from the cache and stop the heartbeat in the background via
     * {@link QueryHeartbeat#stopWithoutNotifyingListener()}. The heartbeat is removed from the cache before this method returns, but its nodes may still exist
     * in Zookeeper until it is stopped.
     *
     * @param queryId
     *            the query ID
     * @return true if a heartbeat was present in, and removed from, the cache for the query ID, or false otherwise
     * @throws NullPointerException
     *             if queryId is null
     */
    public boolean stopAndRemove(String queryId) {
        log.trace("Stopping and removing heartbeat for query {}", queryId);
        QueryHeartbeat heartbeat = this.cache.asMap().remove(queryId);
        stopHeartbeatInBackground(heartbeat);
        return heartbeat != null;
    }

    /**
     * Submit the given heartbeat to {@link #stopExecutor} to be stopped via {@link #stopHeartbeat(QueryHeartbeat)}. If this cache has been closed, the
     * heartbeat is stopped in the calling thread instead.
     *
     * @param heartbeat
     *            the heartbeat to stop
     */
    private void stopHeartbeatInBackground(QueryHeartbeat heartbeat) {
        if (heartbeat != null) {
            try {
                stopExecutor.execute(() -> stopHeartbeat(heartbeat));
            } catch (RejectedExecutionException e) {
                log.debug("Stop executor is shut down, stopping heartbeat for query {} in the calling thread", heartbeat.getQueryId());
                stopHeartbeat(heartbeat);
            }
        }
    }

    /**
     * Attempt to stop the given heartbeat via {@link QueryHeartbeat#stopWithoutNotifyingListener()}.
     *
     * @param heartbeat
     *            the heartbeat to stop
     */
    private void stopHeartbeat(QueryHeartbeat heartbeat) {
        if (heartbeat != null) {
            try {
                heartbeat.stopWithoutNotifyingListener();
            } catch (Exception e) {
                log.error("Error stopping heartbeat for query {}", heartbeat.getQueryId(), e);
            }
        }
    }

    /**
     * Closes this {@link QueryHeartbeatCache} and cleans up its internal resources. If the given client is connected, this waits up to the stop executor
     * timeout ({@value #DEFAULT_STOP_EXECUTOR_TIMEOUT_SECONDS} seconds by default) for all heartbeats to be stopped, including those already submitted to be
     * stopped in the background, and then interrupts any stops still pending. Otherwise, heartbeats already submitted to be stopped will continue to be stopped
     * in the background without waiting.
     *
     * @param client
     *            the Zookeeper client used to create the heartbeats in this cache
     * @throws NullPointerException
     *             if the client is null
     */
    public void close(CuratorFramework client) {
        // Mark this cache as closed first so that no new heartbeats are added while closing.
        closed.set(true);
        try {
            Preconditions.checkNotNull(client, "client must not be null");

            if (log.isDebugEnabled()) {
                String adverb = ZkUtils.isConnected(client) ? "" : "not ";
                log.debug("Closing. Zookeeper client is {}connected, so heartbeats will {}be deleted.", adverb, adverb);
            }

            // Close the cleanup executor.
            closeCleanupExecutor();

            // If the client is connected, remove and stop each heartbeat in the cache to gracefully delete the ephemeral nodes. If the client is not
            // connected, we do not want to call any of the QueryHeartbeat stop methods, as the retry policy for the backing PersistentNode may attempt
            // multiple times to reconnect to Zookeeper before giving up. This would potentially cause a significant delay in shutting down the cache. Any
            // heartbeats not stopped here are cleared from the cache in the finally block below.
            if (ZkUtils.isConnected(client)) {
                try {
                    for (String queryId : this.cache.asMap().keySet()) {
                        // If the client connection is lost, leave the remaining heartbeats to be cleared in the finally block.
                        if (!ZkUtils.isConnected(client)) {
                            break;
                        }
                        try {
                            QueryHeartbeat heartbeat = this.cache.asMap().remove(queryId);
                            stopHeartbeatInBackground(heartbeat);
                        } catch (Exception e) {
                            log.error("Error stopping heartbeat for query {}", queryId, e);
                        }
                    }
                } catch (Exception e) {
                    log.error("Error clearing heartbeat cache", e);
                }
            }

            // Wait for all pending stops to complete only if the client is still connected. Otherwise, allow them to complete in the background.
            closeStopExecutor(ZkUtils.isConnected(client));
        } finally {
            // Ensure the executors are shut down and the cache is cleared even if an error occurred above. These calls have no effect if already done.
            this.cleanupExecutor.shutdown();
            this.stopExecutor.shutdown();
            this.cache.invalidateAll();
        }
    }

    /**
     * Close the cleanup executor.
     */
    private void closeCleanupExecutor() {
        // The cleanup task only iterates over the in-memory cache, so there is nothing worth waiting for. Interrupt any cleanup in progress.
        this.cleanupExecutor.shutdownNow();
    }

    /**
     * Close the stop executor.
     *
     * @param waitForTasks
     *            whether to wait for tasks to complete while shutting down.
     */
    private void closeStopExecutor(boolean waitForTasks) {
        try {
            if (waitForTasks) {
                boolean shutdown = ThreadUtils.shutdownAndWait(this.stopExecutor, this.stopExecutorTimeout, this.stopExecutorTimeoutUnit);
                if (!shutdown) {
                    // Interrupt the remaining stops so that they do not continue to run after the client is closed. Their ephemeral nodes will be removed
                    // by Zookeeper when the client's session ends.
                    int abandoned = this.stopExecutor.shutdownNow().size();
                    log.warn("Stop executor did not terminate within {} {}, interrupted the stop in progress and abandoned {} pending stops",
                                    this.stopExecutorTimeout, this.stopExecutorTimeoutUnit, abandoned);
                }
            } else {
                this.stopExecutor.shutdown();
            }

        } catch (Exception e) {
            log.error("Error shutting down stop executor", e);
        }
    }

    /**
     * A simple listener that can be used to listen for when to evict a {@link QueryHeartbeat} from the cache.
     */
    private static class HeartbeatStoppedListener implements Consumer<String> {

        private final QueryHeartbeatCache cache;

        public HeartbeatStoppedListener(QueryHeartbeatCache cache) {
            this.cache = cache;
        }

        @Override
        public void accept(String queryId) {
            this.cache.stopAndRemove(queryId);
        }
    }
}
