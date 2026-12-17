package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.QUERIES_ROOT_PATH;

import java.io.ByteArrayInputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.commons.lang3.tuple.Triple;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.hadoop.io.WritableUtils;

import com.google.common.base.Preconditions;

import datawave.core.common.zookeeper.ZkMaterializedView;

/**
 * This class maintains a local mirror of active query counts for users and systems based off active queries stored in Zookeeper.
 */
final class QueryCountsCache extends ZkMaterializedView {

    private static final Set<CuratorCacheListener.Type> TYPES_OF_INTEREST = Set.of(CuratorCacheListener.Type.NODE_CREATED,
                    CuratorCacheListener.Type.NODE_DELETED);

    /**
     * The local cache of total active queries per user that reflects the activity within Zookeeper.
     */
    private final ConcurrentHashMap<String,AtomicInteger> userQueryCounts = new ConcurrentHashMap<>();

    /**
     * The local cache of total active queries per user and query logic that reflects the activity within Zookeeper.
     */
    private final ConcurrentHashMap<String,AtomicInteger> userQueryLogicCounts = new ConcurrentHashMap<>();

    /**
     * The local cache of total active queries per system that reflects the activity within Zookeeper.
     */
    private final ConcurrentHashMap<String,AtomicInteger> systemQueryCounts = new ConcurrentHashMap<>();

    /**
     * The local cache of total active queries per system and query logic that reflects the activity within Zookeeper.
     */
    private final ConcurrentHashMap<String,AtomicInteger> systemQueryLogicCounts = new ConcurrentHashMap<>();

    /**
     * Tracks which node paths have already had their counts applied, mapped to the user DN, system, and query logic they were counted for. This makes count
     * application idempotent. A create for a path already present here is a no-op, and a delete for a path not present here is a no-op.
     */
    private final Map<String,Triple<String,String,String>> countedQueries = new ConcurrentHashMap<>();

    /**
     * Queries created by this server and counted via {@link #applyLocalCreate(String, String, String, String)} for which a create event has not been received
     * yet. These are retained across rebuilds, since the backing Zookeeper cache may not reflect them yet. Entries are removed when a create or delete event is
     * received for the path.
     */
    private final Map<String,Triple<String,String,String>> unconfirmedCreates = new ConcurrentHashMap<>();

    /**
     * Queries stopped by this server and uncounted via {@link #applyLocalDelete(String)} for which a delete event has not been received yet. These are not
     * counted by rebuilds or by late create events, since the backing Zookeeper cache may still reflect them. Entries are removed when a delete event is
     * received for the path.
     */
    private final Set<String> unconfirmedDeletes = ConcurrentHashMap.newKeySet();

    /**
     * The system limit provider. This is used to determine whether systems count towards user limits when incrementing counts.
     */
    private SystemLimitProvider systemLimitProvider;

    QueryCountsCache(CuratorFramework client, SystemLimitProvider systemLimitProvider) {
        super(client, QUERIES_ROOT_PATH, TYPES_OF_INTEREST);
        this.systemLimitProvider = systemLimitProvider;
        start();
    }

    @Override
    protected void handleCreate(ChildData childData) {
        String path = childData.getPath();
        // If the query was already stopped by this server, do not count it. Its delete event will follow.
        if (unconfirmedDeletes.contains(path)) {
            log.trace("Node {} was already stopped locally, skipping create event", path);
            return;
        }
        unconfirmedCreates.remove(path);
        applyCreate(childData);
    }

    @Override
    protected void handleDelete(ChildData childData) {
        String path = childData.getPath();
        unconfirmedCreates.remove(path);
        unconfirmedDeletes.remove(path);
        applyDelete(path);
    }

    /**
     * Count the given query, which was just created in Zookeeper by this server, without waiting for its create event. This allows limit checks made by this
     * server to immediately reflect queries it has started. The later create event for the query will be a no-op.
     *
     * @param queryId
     *            the query ID
     * @param userDn
     *            the normalized user DN
     * @param system
     *            the normalized system
     * @param queryLogic
     *            the normalized query logic
     */
    void applyLocalCreate(String queryId, String userDn, String system, String queryLogic) {
        String path = ActiveQueryTracker.getQueryIdPath(queryId);
        Triple<String,String,String> data = Triple.of(userDn, system, queryLogic);
        // Obtain the write lock so that this does not interleave with the handling of events for the same path.
        writeLock().lock();
        try {
            // Only track the query as unconfirmed if its create event has not already been received.
            if (applyCreate(path, data)) {
                unconfirmedCreates.put(path, data);
            }
        } finally {
            writeLock().unlock();
        }
    }

    /**
     * Stop counting the given query, which was just stopped by this server, without waiting for its delete event. This allows limit checks made by this server
     * to immediately reflect queries it has stopped. The later delete event for the query will be a no-op.
     *
     * @param queryId
     *            the query ID
     */
    void applyLocalDelete(String queryId) {
        String path = ActiveQueryTracker.getQueryIdPath(queryId);
        // Obtain the write lock so that this does not interleave with the handling of events for the same path.
        writeLock().lock();
        try {
            unconfirmedCreates.remove(path);
            // Only track the query as unconfirmed if it was counted, in which case its node exists and a delete event will follow.
            if (applyDelete(path)) {
                unconfirmedDeletes.add(path);
            }
        } finally {
            writeLock().unlock();
        }
    }

    @Override
    protected void rebuildLocalCaches() {
        writeLock().lock();
        try {
            // Clear the count maps and the idempotency-tracking set together, so they stay consistent.
            countedQueries.clear();
            userQueryCounts.clear();
            userQueryLogicCounts.clear();
            systemQueryCounts.clear();
            systemQueryLogicCounts.clear();

            // Stop tracking queries stopped by this server whose nodes are no longer present, if the backing Zookeeper cache reflects Zookeeper. Their delete
            // events will never arrive, e.g. if the nodes were deleted before a replacement cache loaded the node tree after a reconnect. If the cache does not
            // reflect Zookeeper yet, a missing node may not have been loaded, so the queries remain tracked until their delete events.
            if (isSynced()) {
                unconfirmedDeletes.removeIf((path) -> getNode(path).isEmpty());
            }

            // Recount the active queries, excluding those already stopped by this server.
            currentNodes().filter((node) -> !unconfirmedDeletes.contains(node.getPath())).forEach((node) -> {
                unconfirmedCreates.remove(node.getPath());
                applyCreate(node);
            });

            // Recount the queries started by this server that the backing Zookeeper cache does not reflect yet.
            unconfirmedCreates.forEach(this::applyCreate);
        } finally {
            writeLock().unlock();
        }

    }

    /**
     * Increment the counts for the given node if it has not already been counted.
     *
     * @param node
     *            the node
     */
    private void applyCreate(ChildData node) {
        Triple<String,String,String> data;
        try {
            data = parseData(node.getData());
        } catch (Exception e) {
            log.error("Failed to parse data for node {}", node.getPath(), e);
            return;
        }
        applyCreate(node.getPath(), data);
    }

    /**
     * Increment the counts for the given data if the given path has not already been counted.
     *
     * @param path
     *            the node path
     * @param data
     *            the user DN, system, and query logic of the query
     * @return true if the counts were incremented, or false if the path was already counted
     */
    private boolean applyCreate(String path, Triple<String,String,String> data) {
        // putIfAbsent() returns null only if the path wasn't already tracked, which is the only case where we want to increment the counts.
        if (countedQueries.putIfAbsent(path, data) == null) {
            log.trace("Incrementing counts for user: {}, system: {}, queryLogic: {} for node {}", data.getLeft(), data.getMiddle(), data.getRight(), path);
            adjustCounts(data, 1);
            return true;
        } else {
            log.trace("Node {} was already counted, skipping duplicate create", path);
            return false;
        }
    }

    /**
     * Decrement the counts for the given path if it has been counted.
     *
     * @param path
     *            the node path
     * @return true if the counts were decremented, or false if the path was not counted
     */
    private boolean applyDelete(String path) {
        // remove() returns non-null only if the path was tracked, which is the only case where we want to decrement the counts.
        Triple<String,String,String> data = countedQueries.remove(path);
        if (data != null) {
            log.trace("Decrementing counts for user: {}, system: {}, queryLogic: {} for node {}", data.getLeft(), data.getMiddle(), data.getRight(), path);
            adjustCounts(data, -1);
            return true;
        } else {
            log.trace("Node {} was not tracked as counted, skipping delete", path);
            return false;
        }
    }

    /**
     * Adjust the counts for the user, system, and query logic extracted from the given node by the given delta.
     *
     * @param data
     *            the data parsed from the node
     * @param delta
     *            the delta
     */
    private void adjustCounts(Triple<String,String,String> data, int delta) {
        String userDn = data.getLeft();
        String system = data.getMiddle();
        String queryLogic = data.getRight();
        try {
            modifyCount(systemQueryCounts, system, delta);
            modifyCount(systemQueryLogicCounts, getOwnerQueryLogicKey(system, queryLogic), delta);

            if (systemLimitProvider.countsAgainstUserLimit(system)) {
                modifyCount(userQueryCounts, userDn, delta);
                modifyCount(userQueryLogicCounts, getOwnerQueryLogicKey(userDn, queryLogic), delta);
            }
        } catch (Exception e) {
            log.error("Failed to adjusts counts for user: {}, system: {}, queryLogic: {} by {}", userDn, system, queryLogic, delta, e);
        }
    }

    /**
     * Compute the value for the mapping with the given key in the given map after applying the given delta.
     *
     * @param map
     *            the map
     * @param key
     *            the mapping key
     * @param delta
     *            the value delta
     */
    private void modifyCount(Map<String,AtomicInteger> map, String key, int delta) {
        map.compute(key, (k, existingValue) -> {
            // If there is no existing mapping, return a new mapping only if the value will be greater than 0.
            if (existingValue == null) {
                return delta > 0 ? new AtomicInteger(delta) : null;
            } else {
                // If there is an existing mapping, modify the value by the delta. If the updated value is 0 or less, delete the mapping. Otherwise, return
                // the updated value.
                return existingValue.addAndGet(delta) <= 0 ? null : existingValue;
            }
        });
    }

    /**
     * Set the {@link SystemLimitProvider} for this {@link QueryCountsCache}. This will trigger a rebuild of the internal count maps.
     *
     * @param systemLimitProvider
     *            the system limit provider
     */
    void setSystemLimitProvider(SystemLimitProvider systemLimitProvider) {
        Preconditions.checkNotNull(systemLimitProvider, "system limit provider cannot be null");
        writeLock().lock();
        try {
            this.systemLimitProvider = systemLimitProvider;
            rebuild();
        } finally {
            writeLock().unlock();
        }
    }

    /**
     * Return the total active queries for the given user.
     *
     * @param userDn
     *            the user DN
     * @return the total active queries
     */
    int getTotalUserQueries(String userDn) {
        return getCount(userDn, userQueryCounts);
    }

    /**
     * Return the total active queries for the given user with the given query logic.
     *
     * @param userDn
     *            the user DN
     * @param queryLogic
     *            the query logic
     * @return the total active queries
     */
    int getTotalUserQueries(String userDn, String queryLogic) {
        return getCount(getOwnerQueryLogicKey(userDn, queryLogic), userQueryLogicCounts);
    }

    /**
     * Return the total active queries for the given system.
     *
     * @param system
     *            the system
     * @return the total active queries
     */
    int getTotalSystemQueries(String system) {
        return getCount(system, systemQueryCounts);
    }

    /**
     * Return the total active queries for the given system with the given query logic.
     *
     * @param system
     *            the system
     * @param queryLogic
     *            the query logic
     * @return the total active queries
     */
    int getTotalSystemQueries(String system, String queryLogic) {
        return getCount(getOwnerQueryLogicKey(system, queryLogic), systemQueryLogicCounts);
    }

    /**
     * Return the count in the given map for the given key after obtaining a read lock for the given lock.
     *
     * @param key
     *            the map key
     * @param map
     *            the map
     * @return the count for the given key in the map, defaulting to 0
     */
    private int getCount(String key, ConcurrentHashMap<String,AtomicInteger> map) {
        readLock().lock();
        try {
            AtomicInteger count = map.get(key);
            return count != null ? count.get() : 0;
        } finally {
            readLock().unlock();
        }
    }

    /**
     * Return the given owner and query logic as a String joined by a colon.
     *
     * @param owner
     *            the owner
     * @param queryLogic
     *            the query logic
     * @return the combined String
     */
    private static String getOwnerQueryLogicKey(String owner, String queryLogic) {
        return owner + ":" + queryLogic;
    }

    /**
     * Parses and returns a {@link Triple} with the user DN, system, and query logic in that order.
     *
     * @param data
     *            the data to parse
     * @return the triple
     */
    private static Triple<String,String,String> parseData(byte[] data) {
        try {
            DataInput dataInput = new DataInputStream(new ByteArrayInputStream(data));
            String userDn = WritableUtils.readString(dataInput);
            String system = WritableUtils.readString(dataInput);
            String queryLogic = WritableUtils.readString(dataInput);
            return Triple.of(userDn, system, queryLogic);
        } catch (Exception e) {
            throw new QueryLimitException("Failed to parse data byte array", e);
        }
    }

    /**
     * Clears the local caches.
     *
     * @see ZkMaterializedView#close()
     */
    @Override
    protected void onClose() {
        this.countedQueries.clear();
        this.unconfirmedCreates.clear();
        this.unconfirmedDeletes.clear();
        this.userQueryCounts.clear();
        this.userQueryLogicCounts.clear();
        this.systemQueryCounts.clear();
        this.systemQueryLogicCounts.clear();
    }
}
