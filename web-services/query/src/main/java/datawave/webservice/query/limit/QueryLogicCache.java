package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.QUERY_LOGICS_ROOT_PATH;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CopyOnWriteArraySet;
import java.util.function.Consumer;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;

import datawave.core.common.zookeeper.ZkMaterializedView;

/**
 * This class maintains a local mirror of query logics stored in Zookeeper when tracking active queries.
 */
final class QueryLogicCache extends ZkMaterializedView {

    private static final Set<CuratorCacheListener.Type> TYPES_OF_INTEREST = Set.of(CuratorCacheListener.Type.NODE_CREATED,
                    CuratorCacheListener.Type.NODE_DELETED);

    /**
     * The starting index to use when extracting a query logic from a distinct query logic path.
     */
    private static final int QUERY_LOGIC_SUBSTRING_START_INDEX = QUERY_LOGICS_ROOT_PATH.length() + 1;

    /**
     * The local mirror of query logics. Writes are expected to happen infrequently.
     */
    private final Set<String> queryLogics;

    /**
     * The list of listeners that will be notified of updates to {@link #queryLogics}. Writes are expected to happen infrequently.
     */
    private final List<QueryLogicsUpdateListener> listeners;

    /**
     * Query logics added by this server via {@link #applyLocalCreate(String)} for which a create event has not been received yet. These are retained across
     * rebuilds, since the backing Zookeeper cache may not reflect them yet. Entries are removed when a create or delete event is received for the query logic.
     */
    private final Set<String> unconfirmedCreates = ConcurrentHashMap.newKeySet();

    QueryLogicCache(CuratorFramework client) {
        super(client, QUERY_LOGICS_ROOT_PATH, TYPES_OF_INTEREST);
        queryLogics = new CopyOnWriteArraySet<>();
        listeners = new CopyOnWriteArrayList<>();
        start();
    }

    @Override
    protected void handleCreate(ChildData childData) {
        String queryLogic = getQueryLogic(childData.getPath());
        log.debug("Adding query logic: {}", queryLogic);
        this.unconfirmedCreates.remove(queryLogic);
        this.queryLogics.add(queryLogic);
        notifyCreate(queryLogic);
    }

    /**
     * Add the given query logic, which was just tracked in Zookeeper by this server, without waiting for its create event. This allows limit checks made by
     * this server to immediately reflect query logics it has tracked. Listeners are notified only if the query logic was not already present, in which case the
     * query logic is retained across rebuilds until its create or delete event is received.
     *
     * @param queryLogic
     *            the normalized query logic
     */
    void applyLocalCreate(String queryLogic) {
        // Use the write lock so that a create event cannot be handled between adding the query logic and tracking it as unconfirmed, which would leave it
        // unconfirmed until a delete event.
        writeLock().lock();
        try {
            if (this.queryLogics.add(queryLogic)) {
                log.debug("Adding locally tracked query logic: {}", queryLogic);
                this.unconfirmedCreates.add(queryLogic);
                notifyCreate(queryLogic);
            }
        } finally {
            writeLock().unlock();
        }
    }

    /**
     * Notify all listeners of the creation of the given query logic.
     *
     * @param queryLogic
     *            the query logic
     */
    private void notifyCreate(String queryLogic) {
        this.listeners.forEach((listener) -> {
            try {
                listener.forCreate(queryLogic);
            } catch (Exception e) {
                log.error("Error thrown by listener {} notified of creation of query logic {}", listener, queryLogic, e);
            }
        });
    }

    @Override
    protected void handleDelete(ChildData childData) {
        String queryLogic = getQueryLogic(childData.getPath());
        log.trace("Deleting query logic: {}", queryLogic);
        this.unconfirmedCreates.remove(queryLogic);
        this.queryLogics.remove(queryLogic);
        notifyDelete(queryLogic);
    }

    /**
     * Notify all listeners of the deletion of the given query logic.
     *
     * @param queryLogic
     *            the query logic
     */
    private void notifyDelete(String queryLogic) {
        this.listeners.forEach((listener) -> {
            try {
                listener.forDelete(queryLogic);
            } catch (Exception e) {
                log.error("Error thrown by listener {} notified of deletion of query logic {}", listener, queryLogic, e);
            }
        });
    }

    @Override
    protected void rebuildLocalCaches() {
        writeLock().lock();
        try {
            // Keep the previous query logics so that listeners can be notified of any differences, e.g. for nodes created or deleted while disconnected.
            Set<String> previousQueryLogics = Set.copyOf(this.queryLogics);
            this.queryLogics.clear();
            // Update the local mirror set with the query logics.
            // @formatter:off
            currentNodes().map(ChildData::getPath)
                            .forEach((path) -> {
                                try{
                                    String queryLogic = getQueryLogic(path);
                                    this.unconfirmedCreates.remove(queryLogic);
                                    this.queryLogics.add(queryLogic);
                                } catch (Exception e){
                                    log.error("Error occurred while adding query logic from node {}", path, e);
                                }
                            });
            // @formatter:on
            // Re-add the query logics tracked by this server that the backing Zookeeper cache does not reflect yet.
            this.queryLogics.addAll(this.unconfirmedCreates);
            log.debug("Rebuilt with querylogics: {}", this.queryLogics);

            // Notify listeners of the query logics that were removed or added by the rebuild.
            previousQueryLogics.stream().filter((queryLogic) -> !this.queryLogics.contains(queryLogic)).forEach(this::notifyDelete);
            this.queryLogics.stream().filter((queryLogic) -> !previousQueryLogics.contains(queryLogic)).forEach(this::notifyCreate);
        } finally {
            writeLock().unlock();
        }
    }

    /**
     * Get the set of query logics.
     *
     * @return the query logics
     */
    Set<String> getQueryLogics() {
        return Set.copyOf(this.queryLogics);
    }

    /**
     * Return whether the given query logic is present in this cache.
     *
     * @param queryLogic
     *            the query logic
     * @return true if the query logic is present, or false otherwise
     */
    boolean contains(String queryLogic) {
        return this.queryLogics.contains(queryLogic);
    }

    /**
     * Add a listener that will be notified of query logic additions and removals.
     *
     * @param listener
     *            the listener
     */
    void addListener(QueryLogicsUpdateListener listener) {
        this.listeners.add(listener);
    }

    /**
     * Add a listener that will be notified of query logic additions and removals, and pass the current query logics to the given initializer. Both are done
     * while holding the write lock, so that no addition or removal can be notified between taking the current query logics and adding the listener. The
     * listener is therefore notified of every change made after the query logics passed to the initializer.
     *
     * @param listener
     *            the listener
     * @param initializer
     *            receives a copy of the current query logics
     */
    void addListener(QueryLogicsUpdateListener listener, Consumer<Set<String>> initializer) {
        writeLock().lock();
        try {
            initializer.accept(getQueryLogics());
            this.listeners.add(listener);
        } finally {
            writeLock().unlock();
        }
    }

    /**
     * Remove the given listener from this {@link QueryLogicCache} by identity.
     *
     * @param listener
     *            the listener to remove
     */
    void removeListener(QueryLogicsUpdateListener listener) {
        this.listeners.removeIf((element) -> element == listener);
    }

    /**
     * Return the query logic portion from a path of the format {@code /distinctQueryLogic/<queryLogic>}.
     *
     * @param path
     *            the path
     * @return the query logic
     */
    private static String getQueryLogic(String path) {
        return path.substring(QUERY_LOGIC_SUBSTRING_START_INDEX);
    }

    /**
     * Clears the listeners and the local cache.
     *
     * @see ZkMaterializedView#close()
     */
    @Override
    protected void onClose() {
        this.listeners.clear();
        this.queryLogics.clear();
        this.unconfirmedCreates.clear();
    }
}
