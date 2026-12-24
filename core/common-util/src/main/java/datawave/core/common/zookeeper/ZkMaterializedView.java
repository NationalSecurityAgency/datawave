package datawave.core.common.zookeeper;

import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.util.stream.Stream;

import org.apache.commons.lang3.StringUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.ChildData;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.recipes.cache.CuratorCacheListenerBuilder;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;

/**
 * Provides base functionality for creating a customized view of a Zookeeper node tree backed by a {@link CuratorCache} instance.
 * <ul>
 * <li>A {@link CuratorCacheListener} will be added to the {@link CuratorCache} to update local views to reflect an initial build, or node
 * creation/changes/deletions.</li>
 * <li>A connection state listener will be registered with the client used to create the {@link ZkMaterializedView} that will automatically mark the
 * {@link ZkMaterializedView} as unhealthy if the connection ever reaches a state of suspended, lost, or read-only. A read-only connection is to a server that
 * has lost its quorum, and so may serve stale data.</li>
 * <li>If the backing client reconnects to Zookeeper, the {@link CuratorCache} is replaced with a new one, since a {@link CuratorCache} does not signal when it
 * has caught up with changes made while disconnected. The {@link ZkMaterializedView} stays unhealthy until the new cache has loaded the node tree, at which
 * point the local views are rebuilt from it and the {@link ZkMaterializedView} is put back into a healthy state.</li>
 * </ul>
 */
public abstract class ZkMaterializedView {

    protected final Logger log = LoggerFactory.getLogger(getClass());

    public static final Set<CuratorCacheListener.Type> ALL_TYPES = Set.copyOf(EnumSet.allOf(CuratorCacheListener.Type.class));

    /**
     * A lock that controls access when the local views are modified or rebuilt entirely.
     */
    private final ReadWriteLock lock = new ReentrantReadWriteLock();

    /**
     * Whether this view is considered healthy.
     */
    private final AtomicBoolean healthy = new AtomicBoolean(false);

    /**
     * The Zookeeper cache. Created by {@link #start()}, and replaced with a new cache when the client reconnects, while holding the write lock.
     */
    private volatile CuratorCache cache;

    /**
     * The Zookeeper client.
     */
    private final CuratorFramework client;

    /**
     * The path of the root node of the node tree to watch.
     */
    private final String path;

    /**
     * The event types of interest, used to create the listener for each new {@link #cache}.
     */
    private final Set<CuratorCacheListener.Type> eventsOfInterest;

    /**
     * Whether the current {@link #cache} has finished loading the node tree, and the connection has not been interrupted since. The view is only marked healthy
     * by {@link #rebuild()} while this is true. Only modified while holding the write lock.
     */
    private volatile boolean synced = false;

    /**
     * The listener that updates this view's health when the client's connection state changes.
     */
    private final ConnectionStateListener connectionStateListener;

    /**
     * Whether {@link #start()} has been called.
     */
    private final AtomicBoolean started = new AtomicBoolean(false);

    /**
     * Whether {@link #close()} has been called. Only modified while holding the write lock.
     */
    private volatile boolean closed = false;

    /**
     * Create a new {@link ZkMaterializedView} of the node tree at the given path that handles all event types.
     *
     * @param client
     *            the Zookeeper client to use when creating the underlying Zookeeper cache
     * @param path
     *            the path of the root node of the node tree to watch
     * @see #ZkMaterializedView(CuratorFramework, String, Set)
     */
    protected ZkMaterializedView(CuratorFramework client, String path) {
        this(client, path, ALL_TYPES);
    }

    /**
     * Create a new {@link ZkMaterializedView} of the node tree at the given path with the given Zookeeper client. The underlying Zookeeper cache will not be
     * created, and no connection state listener will be registered with the client until {@link #start()} is called. Subclasses should call {@link #start()}
     * only once their own fields are initialized, so that an override of {@link #createCuratorCache(CuratorFramework)} may use them.
     *
     * @param client
     *            the Zookeeper client to use when creating the underlying Zookeeper cache
     * @param path
     *            the path of the root node of the node tree to watch
     * @param eventsOfInterest
     *            the event types of interest to add listeners for
     * @throws NullPointerException
     *             if client or eventsOfInterest is null
     * @throws IllegalArgumentException
     *             if the path is null or blank
     * @throws IllegalStateException
     *             if the client is not connected to Zookeeper
     */
    protected ZkMaterializedView(CuratorFramework client, String path, Set<CuratorCacheListener.Type> eventsOfInterest) {
        ZkUtils.checkConnected(client);
        Preconditions.checkArgument(!StringUtils.isBlank(path), "path must not be blank");
        Preconditions.checkNotNull(eventsOfInterest, "events of interest must not be null");

        this.client = client;
        this.path = path;
        this.eventsOfInterest = Set.copyOf(eventsOfInterest);
        this.connectionStateListener = createConnectionStateListener();
    }

    /**
     * Create the underlying Zookeeper cache, register the connection state listener with the client, and start the cache. The view will be rebuilt and marked
     * healthy once the cache has finished initializing. If any step fails, the listener is removed, the cache (if created) is closed, and the view is closed.
     *
     * @throws IllegalStateException
     *             if this view has already been started or has been closed
     * @throws RuntimeException
     *             if the cache could not be created or started, or the listener could not be registered
     */
    protected void start() {
        // Hold the write lock so that a concurrent close() cannot run between the state checks and starting the cache.
        lock.writeLock().lock();
        try {
            Preconditions.checkState(!closed, "view has been closed");
            Preconditions.checkState(started.compareAndSet(false, true), "view has already been started");
            try {
                this.cache = createListenedCuratorCache();
                // Register the listener before starting the cache, so that no connection state change after the cache starts is missed. A change delivered
                // while this method runs waits for the write lock, and so is handled once the cache has started.
                this.client.getConnectionStateListenable().addListener(this.connectionStateListener);
                this.cache.start();
            } catch (Exception e) {
                // Mark the view closed, so that a connection state change already delivered to the listener does not start a replacement cache.
                closed = true;
                try {
                    this.client.getConnectionStateListenable().removeListener(this.connectionStateListener);
                } catch (Exception e1) {
                    e.addSuppressed(e1);
                }
                if (this.cache != null) {
                    try {
                        this.cache.close();
                    } catch (Exception e1) {
                        e.addSuppressed(e1);
                    }
                }
                throw new RuntimeException("Error when starting view", e);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Create a new {@link CuratorCache} with a listener that passes its events to the listener returned by {@link #getCuratorCacheListener(Set)}, only while it
     * is the current {@link #cache}. This ensures that events already queued by a replaced cache are not applied after its replacement.
     *
     * @return the new cache, not yet started
     */
    private CuratorCache createListenedCuratorCache() {
        CuratorCache newCache = createCuratorCache(client);
        newCache.listenable().addListener(new CurrentCacheListener(newCache, getCuratorCacheListener(eventsOfInterest)));
        return newCache;
    }

    /**
     * Replace the {@link CuratorCache} with a new one that loads the node tree from Zookeeper. The view stays unhealthy until the new cache has finished
     * loading, when it is rebuilt from the new cache. If the new cache cannot be started, the view stays unhealthy until the next reconnect.
     */
    private void replaceCuratorCache() {
        lock.writeLock().lock();
        try {
            if (closed) {
                log.debug("View is closed, skipping replacement of curator cache");
                return;
            }
            markUnhealthy();
            log.debug("Replacing curator cache to reload the node tree from Zookeeper");
            try {
                this.cache.close();
            } catch (Exception e) {
                log.warn("Error when closing replaced curator cache", e);
            }
            this.cache = createListenedCuratorCache();
            try {
                this.cache.start();
            } catch (Exception e) {
                log.error("Error when starting replacement curator cache, view will remain unhealthy until the next reconnect", e);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Create and return a new {@link CuratorCacheListener} that will perform the following actions based on cache events:
     * <ul>
     * <li>Cache initialization: When the cache has completed initialization, {@link #rebuild()} will be called to build the initial view.</li>
     * <li>If {@link CuratorCacheListener.Type#NODE_CREATED} is given, created nodes will be passed to {@link #handleCreate(ChildData)}.</li>
     * <li>If {@link CuratorCacheListener.Type#NODE_CHANGED} is given, modified nodes be passed to {@link #handleChange(ChildData, ChildData)}.</li>
     * <li>If {@link CuratorCacheListener.Type#NODE_DELETED} is given, deleted nodes will be passed to {@link #handleDelete(ChildData)}.</li>
     * </ul>
     * Events for the root node at {@link #getPath()} are ignored. An exception thrown by a handler is rethrown as a {@link HandlerException}, which
     * {@link CurrentCacheListener} passes to {@link #onHandlerError(CuratorCacheListener.Type, ChildData, Exception)}. Package-private for testing.
     *
     * @return the listener
     */
    CuratorCacheListener getCuratorCacheListener(Set<CuratorCacheListener.Type> eventsOfInterest) {
        // Create an initial builder that will listen for when the cache is initialized.
        CuratorCacheListenerBuilder builder = CuratorCacheListener.builder();
        builder.forInitialized(() -> {
            log.trace("Cache initialized");
            try {
                rebuild();
            } catch (Exception e) {
                log.error("Error occurred while rebuilding cache", e);
            }
        });

        // Add listeners for each event type of interest.
        for (CuratorCacheListener.Type type : eventsOfInterest) {
            switch (type) {
                case NODE_CREATED:
                    builder.forCreates((node) -> handleEvent(type, node, () -> handleCreate(node)));
                    break;
                case NODE_CHANGED:
                    builder.forChanges((oldNode, node) -> handleEvent(type, node, () -> handleChange(oldNode, node)));
                    break;
                case NODE_DELETED:
                    builder.forDeletes((node) -> handleEvent(type, node, () -> handleDelete(node)));
                    break;
                default:
                    throw new IllegalArgumentException("Unhandled event type " + type);

            }
        }
        return builder.build();
    }

    /**
     * Run the given handler for an event of the given type while holding the read lock, unless the node is the root node. The read lock allows concurrent
     * events, but blocks if {@link #rebuild()} is holding the write lock.
     *
     * @param type
     *            the event type
     * @param node
     *            the node, or the new node for a change
     * @param handler
     *            the handler
     * @throws HandlerException
     *             if the handler throws an exception
     */
    private void handleEvent(CuratorCacheListener.Type type, ChildData node, Runnable handler) {
        if (isRoot(node)) {
            log.trace("Ignoring {} event for root node {}", type, node.getPath());
            return;
        }
        lock.readLock().lock();
        try {
            log.trace("Handling {} event for node {}", type, node.getPath());
            handler.run();
        } catch (Exception e) {
            throw new HandlerException(type, node, e);
        } finally {
            lock.readLock().unlock();
        }
    }

    /**
     * Return a {@link ConnectionStateListener} that will mark this {@link ZkMaterializedView} as unhealthy when the backing Zookeeper client connection state
     * changes to a state other than {@link ConnectionState#CONNECTED} or {@link ConnectionState#RECONNECTED}. If the state changes to
     * {@link ConnectionState#RECONNECTED}, the {@link CuratorCache} will be replaced, and the local caches will be rebuilt once the new cache has loaded the
     * node tree. Then, unless this view has been closed, {@link #onConnectionStateChanged(ConnectionState)} is called without holding any lock.
     *
     * @return the new state listener
     */
    private ConnectionStateListener createConnectionStateListener() {
        return (client, newState) -> {
            switch (newState) {
                case CONNECTED:
                    log.trace("Connection state: {}, nothing to do", newState);
                    break;
                case RECONNECTED:
                    log.trace("Connection state: {}, replacing curator cache", newState);
                    replaceCuratorCache();
                    break;

                case SUSPENDED:
                case LOST:
                case READ_ONLY:
                    log.trace("Connection state: {}, marking cache unhealthy", newState);
                    markUnhealthy();
                    break;
                default:
                    log.warn("Unexpected Zookeeper connection state {}, marking cache unhealthy.", newState);
                    markUnhealthy();
            }

            if (closed) {
                return;
            }
            try {
                onConnectionStateChanged(newState);
            } catch (Exception e) {
                log.error("Error occurred while handling connection state {}", newState, e);
            }
        };
    }

    /**
     * Whether this {@link ZkMaterializedView} is considered in a healthy state.
     *
     * @return true if healthy, or false otherwise
     */
    public boolean isHealthy() {
        return healthy.get();
    }

    /**
     * Return whether the current {@link CuratorCache} has finished loading the node tree, and the connection has not been interrupted since. When called from
     * {@link #rebuildLocalCaches()}, this indicates whether the cache's contents reflect Zookeeper, so that a node missing from it can be taken as deleted.
     *
     * @return true if the cache is synced, or false otherwise
     */
    protected boolean isSynced() {
        return synced;
    }

    /**
     * Return the read lock. Node events are handled while holding it, so that they may be handled concurrently with each other, but never during a rebuild.
     *
     * @return the read lock
     */
    protected final Lock readLock() {
        return lock.readLock();
    }

    /**
     * Return the write lock. Rebuilds, cache replacement, and {@link #close()} hold it.
     *
     * @return the write lock
     */
    protected final Lock writeLock() {
        return lock.writeLock();
    }

    /**
     * Return the path of the root node of the node tree this view watches.
     *
     * @return the path
     */
    protected final String getPath() {
        return path;
    }

    /**
     * Return the nodes in the current {@link CuratorCache}, other than the root node. Hold the read or write lock while consuming the stream, so that the cache
     * is not replaced meanwhile.
     *
     * @return the nodes, or an empty stream if {@link #start()} has not created the cache yet
     */
    protected final Stream<ChildData> currentNodes() {
        CuratorCache current = cache;
        return current == null ? Stream.empty() : current.stream().filter((node) -> !isRoot(node));
    }

    /**
     * Return the node at the given path in the current {@link CuratorCache}.
     *
     * @param path
     *            the node path
     * @return the node, or empty if it is not present or {@link #start()} has not created the cache yet
     */
    protected final Optional<ChildData> getNode(String path) {
        CuratorCache current = cache;
        return current == null ? Optional.empty() : current.get(path);
    }

    /**
     * Return the current {@link CuratorCache}. Package-private for testing.
     *
     * @return the cache, or null if {@link #start()} has not created it yet
     */
    CuratorCache currentCache() {
        return cache;
    }

    /**
     * Return the listener registered with the client's connection state listenable. Package-private for testing.
     *
     * @return the listener
     */
    ConnectionStateListener connectionStateListener() {
        return connectionStateListener;
    }

    private boolean isRoot(ChildData node) {
        return node.getPath().equals(path);
    }

    /**
     * Mark this {@link ZkMaterializedView} as in a healthy state.
     */
    private void markHealthy() {
        lock.writeLock().lock();
        try {
            healthy.set(true);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Mark this {@link ZkMaterializedView} as in an unhealthy state. It will not be marked healthy again until a new {@link CuratorCache} has loaded the node
     * tree after the client reconnects.
     */
    private void markUnhealthy() {
        lock.writeLock().lock();
        try {
            synced = false;
            healthy.set(false);
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Rebuild the local cache mirrors of this {@link ZkMaterializedView}, and put the cache back into a healthy state if the current {@link CuratorCache} has
     * loaded the node tree and the connection has not been interrupted since. Otherwise, the view stays unhealthy until a new cache has loaded the node tree.
     * Does nothing if this view has been closed, since a connection state event may still be in flight when {@link #close()} is called.
     */
    protected void rebuild() {
        log.debug("Rebuilding local caches");
        lock.writeLock().lock();
        try {
            if (closed) {
                log.debug("View is closed, skipping rebuild");
                return;
            }

            // Mark the view unhealthy while rebuilding, without resetting whether the curator cache is synced.
            healthy.set(false);

            try {
                rebuildLocalCaches();
            } catch (Exception e) {
                log.error("Error occurred while rebuilding local caches", e);
                throw e;
            }

            log.debug("Local caches rebuilt");

            if (synced) {
                markHealthy();
            } else {
                log.debug("Curator cache has not loaded the node tree since the connection was interrupted, view will remain unhealthy");
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Return the new Zookeeper cache that will be used by this {@link ZkMaterializedView}. By default, a cache of the node tree at {@link #getPath()}. An
     * override, e.g. to pass {@link CuratorCache.Options}, must also cache the node tree at {@link #getPath()}. First called by {@link #start()}, and again
     * each time the cache is replaced.
     *
     * @param client
     *            the client to use when creating the cache
     * @return the new cache
     */
    protected CuratorCache createCuratorCache(CuratorFramework client) {
        return CuratorCache.build(client, path);
    }

    /**
     * Update the view to reflect the creation of the given node.
     *
     * @param childData
     *            the node
     */
    protected void handleCreate(ChildData childData) {
        // no-op by default.
    }

    /**
     * Update the view to reflect the deletion of the given node.
     *
     * @param childData
     *            the node
     */
    protected void handleDelete(ChildData childData) {
        // no-op by default.
    }

    /**
     * Update the view to reflect the change of the given node.
     *
     * @param oldChildData
     *            the old child data
     * @param newChildData
     *            the new child data
     */
    protected void handleChange(ChildData oldChildData, ChildData newChildData) {
        // no-op by default.
    }

    /**
     * Called when {@link #handleCreate(ChildData)}, {@link #handleChange(ChildData, ChildData)}, or {@link #handleDelete(ChildData)} throws an exception, in
     * which case the view may no longer reflect the node tree. Called without holding any lock, so that an override may call {@link #rebuild()} to restore the
     * view. Not called once this view has been closed. Logs the exception by default.
     *
     * @param type
     *            the type of the event that was being handled
     * @param node
     *            the node, or the new node for a change
     * @param exception
     *            the exception thrown by the handler
     */
    protected void onHandlerError(CuratorCacheListener.Type type, ChildData node, Exception exception) {
        log.error("Error occurred while handling {} event for node {}", type, node.getPath(), exception);
    }

    /**
     * Called after this view has handled a change of the client's connection state, e.g. marked itself unhealthy, or begun replacing its cache on
     * {@link ConnectionState#RECONNECTED}. Called without holding any lock. Not called once this view has been closed. No-op by default.
     *
     * @param newState
     *            the new connection state
     */
    protected void onConnectionStateChanged(ConnectionState newState) {
        // no-op by default.
    }

    /**
     * Rebuild all local cache mirrors.
     */
    protected abstract void rebuildLocalCaches();

    /**
     * Remove the connection state listener from the client, close the backing Zookeeper cache, mark the cache as unhealthy, and then call {@link #onClose()}
     * while holding the write lock. A closed view cannot be started or rebuilt.
     */
    public final void close() {
        lock.writeLock().lock();
        try {
            closed = true;
            markUnhealthy();
            try {
                log.debug("Removing connection state listener from client");
                this.client.getConnectionStateListenable().removeListener(this.connectionStateListener);
            } catch (Exception e) {
                log.warn("Error when removing connection state listener from client", e);
            }

            if (this.cache != null) {
                try {
                    log.debug("Closing curator cache");
                    this.cache.close();
                } catch (Exception e) {
                    log.warn("Error when closing curator cache", e);
                }
            }

            try {
                onClose();
            } catch (Exception e) {
                log.warn("Error when closing view", e);
            }
        } finally {
            lock.writeLock().unlock();
        }
    }

    /**
     * Release any resources held by this view, such as its local caches. Called by {@link #close()} while holding the write lock, after the backing Zookeeper
     * cache has been closed. May be called more than once, and on a view that was never started.
     */
    protected void onClose() {
        // no-op by default.
    }

    /**
     * Passes the events of a {@link CuratorCache} to a delegate listener only while the cache is the current {@link #cache}. When the cache has finished
     * loading the node tree, the view is marked as synced before the delegate is notified, so that the rebuild it triggers marks the view healthy.
     */
    private class CurrentCacheListener implements CuratorCacheListener {

        private final CuratorCache source;
        private final CuratorCacheListener delegate;

        private CurrentCacheListener(CuratorCache source, CuratorCacheListener delegate) {
            this.source = source;
            this.delegate = delegate;
        }

        @Override
        public void event(Type type, ChildData oldData, ChildData data) {
            HandlerException failure = null;
            // Hold the read lock so that the cache cannot be replaced between the check and handling the event.
            lock.readLock().lock();
            try {
                if (source != cache) {
                    log.trace("Ignoring {} event from replaced curator cache", type);
                    return;
                }
                delegate.event(type, oldData, data);
            } catch (HandlerException e) {
                failure = e;
            } finally {
                lock.readLock().unlock();
            }

            // Report the failure without holding the read lock, so that onHandlerError() may rebuild the view, which requires the write lock.
            if (failure != null && !closed) {
                try {
                    onHandlerError(failure.type, failure.node, failure.handlerException);
                } catch (Exception e) {
                    e.addSuppressed(failure.handlerException);
                    log.error("Error occurred in onHandlerError() for {} event for node {}", failure.type, failure.node.getPath(), e);
                }
            }
        }

        @Override
        public void initialized() {
            // Hold the write lock, since the delegate rebuilds the view.
            lock.writeLock().lock();
            try {
                if (closed || source != cache) {
                    log.trace("Ignoring initialization of replaced or closed curator cache");
                    return;
                }
                // The connection may have been interrupted while the cache was loading, in which case the view must wait for the next reconnect.
                synced = ZkUtils.isConnected(client);
                delegate.initialized();
            } finally {
                lock.writeLock().unlock();
            }
        }
    }

    /**
     * Carries an exception thrown by a node event handler from the listener returned by {@link #getCuratorCacheListener(Set)} to {@link CurrentCacheListener},
     * which passes it to {@link #onHandlerError(CuratorCacheListener.Type, ChildData, Exception)} once it has released the read lock.
     */
    private static final class HandlerException extends RuntimeException {

        private static final long serialVersionUID = 1L;

        private final transient CuratorCacheListener.Type type;
        private final transient ChildData node;
        private final Exception handlerException;

        private HandlerException(CuratorCacheListener.Type type, ChildData node, Exception cause) {
            super("Error occurred while handling " + type + " event for node " + node.getPath(), cause);
            this.type = type;
            this.node = node;
            this.handlerException = cause;
        }
    }
}
