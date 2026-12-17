package datawave.core.common.zookeeper;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.io.FileNotFoundException;
import java.net.InetAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

import org.apache.commons.lang3.StringUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.databind.json.JsonMapper;

import datawave.concurrent.ThreadUtils;

/**
 * <h2>Update Triggers</h2>
 * <p>
 * A publisher that can be triggered to deserialize and publish updates of a configured class to listeners. The publisher leverages Zookeeper and is triggered
 * by changes to Zookeeper nodes. The publisher will be triggered to reload an instance of the configured object when:
 * <ul>
 * <li>The node {@code /<namespace>/path} is created or modified with non-empty data.</li>
 * <li>The node {@code /<namespace>/trigger} is created, modified, or deleted.</li>
 * </ul>
 * <h2>POJO Deserialization</h2>
 * <p>
 * Upon receiving a trigger event, the publisher will attempt to read and deserialize an instance of the configured class from the filepath stored in the data
 * of the node {@code /<namespace>/path}. The filepath is expected to be XML, JSON, or YAML, and must conform to one of the following URI schemes:
 * <ul>
 * <li>A URL: {@code http://path/to/file} or {@code https://path/to/file}.</li>
 * <li>An HDFS file: {@code hdfs://path/to/file}.</li>
 * <li>A local file: {@code file://path/to/file} or {@code /path/to/file}.</li>
 * </ul>
 * <h2>Publishing</h2>
 * <p>
 * If an instance of the class is successfully deserialized from the file, it will be provided to all listeners that have subscribed to the publisher via
 * {@link ZkPojoPublisherImpl#createListener(Consumer)}. The status of the latest triggered attempt will be recorded under the node {@code /<namespace>/attempts
 * /<serverIpAddress>/latest}. The data of the node will contain a {@link PublishAttempt} as JSON.
 * <p>
 * <h2>Namespace Restrictions</h2> Only one publisher per server IP address may use a namespace at a time, so that publishers do not overwrite each other's
 * attempt nodes. During setup, the publisher creates the ephemeral node {@code /<namespace>/attempts/<serverIpAddress>/lock}. If the node is held by another
 * Zookeeper session, setup waits up to {@link ZkPojoPublisherConfiguration#getNamespaceLockTimeout()} for it to be released, and fails otherwise.
 * <p>
 * Publishers with different server IP addresses use different lock nodes, and do not block each other. The lock is released when the publisher's Zookeeper
 * client is closed by {@link #shutdown()}, or when its Zookeeper session expires. If the session expires while the publisher is running, the publisher
 * re-acquires the lock on reconnecting. While the lock is held by another session, the publisher skips reloads rather than recording attempts or publishing.
 */
public class ZkPojoPublisherImpl<T> implements ZkPojoPublisher<T> {

    protected final Logger log = LoggerFactory.getLogger(this.getClass());

    public static final String NODE_PATH = "/path";
    public static final String NODE_TRIGGER = "/trigger";
    public static final String NODE_ATTEMPTS = "/attempts";
    public static final String NODE_LATEST = "/latest";
    public static final String NODE_LOCK = "/lock";

    /**
     * Mapper for writing {@link PublishAttempt} instances to the latest attempt node.
     */
    private static final JsonMapper jsonMapper = new JsonMapper();

    /**
     * The publisher configuration.
     */
    private ZkPojoPublisherConfiguration config;

    /**
     * The POJO type.
     */
    private final Class<T> pojoClass;

    /**
     * Deserializes POJOs from file contents.
     */
    private final PojoDeserializer<T> deserializer;

    /**
     * The finalized path for the node {@code <namespace>/attempts/<serverIpAddress>/latest}
     */
    private String latestAttemptNodePath;

    /**
     * The finalized path for the ephemeral node {@code <namespace>/attempts/<serverIpAddress>/lock}, which is held while this publisher uses the namespace.
     */
    private volatile String lockNodePath;

    /**
     * Whether the node at {@link #lockNodePath} is currently held by the session of {@link #zkClient}. Reloads are skipped while this is false.
     */
    private final AtomicBoolean lockHeld = new AtomicBoolean(false);

    /**
     * Reads the contents of the file specified in the node {@code <namespace>/path}.
     */
    private FileContentReader fileReader;

    /**
     * The listeners that should be supplied with new objects after successful reloads. Listeners remove themselves when closed.
     */
    private final List<ZkPojoListener> listeners = new CopyOnWriteArrayList<>();

    /**
     * The client.
     */
    private CuratorFramework zkClient;

    /**
     * A {@link CuratorCache} that will listen for creates and modifications of the node {@code <namespace>/path}.
     */
    private CuratorCache pathCache;

    /**
     * A {@link CuratorCache} that will listen for creates, modifications, and deletions of the node {@code <namespace>/trigger}
     */
    private CuratorCache triggerCache;

    /**
     * The lock that must be obtained by {@link #setup()} or {@link #shutdown()}, or by any task calling {@link #reloadAndPublish(PublishCause)} in order to
     * perform a reload.
     */
    private final Lock lock = new ReentrantLock();

    /**
     * Whether this {@link ZkPojoPublisherImpl} has been initialized via {@link #setup()}. This will be set to false by {@link #shutdown()}.
     */
    private final AtomicBoolean ready = new AtomicBoolean(false);

    /**
     * Whether {@link #zkClient} is currently connected to Zookeeper, as reported by {@link #connectionStateListener}.
     */
    private final AtomicBoolean zkConnected = new AtomicBoolean(false);

    /**
     * A listener that tracks whether {@link #zkClient} is connected to Zookeeper. While disconnected, reloads are skipped rather than blocking on Zookeeper
     * operations until they time out. If the session is lost, the namespace lock node is deleted by Zookeeper, and is re-acquired on reconnecting. This
     * listener runs on Curator's connection state thread and must not acquire {@link #lock}, since {@link #shutdown()} holds it while closing the client.
     */
    private final ConnectionStateListener connectionStateListener = (client, newState) -> {
        boolean isConnected = newState.isConnected();
        zkConnected.set(isConnected);
        if (isConnected) {
            log.info("Zookeeper connection state changed to {}", newState);
        } else {
            log.warn("Zookeeper connection state changed to {}, reloads will be skipped until reconnected", newState);
        }
        if (newState == ConnectionState.LOST) {
            lockHeld.set(false);
        } else if (newState == ConnectionState.RECONNECTED) {
            checkLock(client);
        }
    };

    /**
     * An executor that runs 1 task, and keeps at most 1 in the queue. If a 3rd task arrives, the one in the queue is discarded for the new one. If a bunch of
     * reloads occur, we are only interested in supplying listeners with the latest reload attempt.
     */
    private ThreadPoolExecutor publishExecutor;

    public ZkPojoPublisherImpl(Class<T> pojoClass) {
        checkNotNull(pojoClass, "pojo class must not be null");
        this.pojoClass = pojoClass;
        this.deserializer = new PojoDeserializer<>(pojoClass);
    }

    public void setConfiguration(ZkPojoPublisherConfiguration config) {
        this.config = config;
    }

    /**
     * Return the configuration supplied via {@link #setConfiguration(ZkPojoPublisherConfiguration)}.
     *
     * @return the configuration, possibly null
     */
    public ZkPojoPublisherConfiguration getConfiguration() {
        return config;
    }

    /**
     * Initialize this {@link ZkPojoPublisherImpl}, starting up internal resources. If setup fails, all resources are released via {@link #shutdown()}.
     */
    public void setup() {
        lock.lock();
        try {
            log.debug("Setting up with pojoClass={}, configuration={}", pojoClass, config);
            // Avoid potentially starting the client and caches multiple times if they are already started.
            if (!ready.get()) {
                validateConfig();
                initPublishExecutor();
                initFileReader();
                initAttemptNodePaths();
                initZkClient();
                acquireLock();
                initZkCaches();
                this.ready.set(true);
            }
        } catch (Exception e) {
            log.error("Failed to set up publisher", e);
            shutdown();
            throw new RuntimeException("Failed to set up publisher", e);
        } finally {
            lock.unlock();
        }
    }

    private void validateConfig() {
        checkNotNull(this.config, "Pojo publisher configuration cannot be null");
        checkArgument(!StringUtils.isBlank(this.config.getNamespace()), "Pojo publisher namespace cannot be null or blank");
        checkNotNull(this.config.getZkClientBuilder(), "Zookeeper client builder cannot be null");
        checkArgument(this.config.getZkClientConnectTimeout() > 0, "Zookeeper client connect timeout must be greater than 0");
        checkNotNull(this.config.getZkClientConnectTimeoutUnit(), "Zookeeper client connect timeout unit cannot be null");
        checkArgument(this.config.getZkCacheInitializationTimeout() > 0, "Zookeeper cache initialization timeout must be greater than 0");
        checkNotNull(this.config.getZkCacheInitializationTimeoutUnit(), "Zookeeper cache initialization timeout unit cannot be null");
        checkArgument(this.config.getNamespaceLockTimeout() > 0, "Namespace lock timeout must be greater than 0");
        checkNotNull(this.config.getNamespaceLockTimeoutUnit(), "Namespace lock timeout unit cannot be null");
        // A lock left behind by a publisher that stopped without closing its client is only released when its session expires, so setup must wait longer.
        int sessionTimeoutMs = this.config.getZkClientBuilder().getSessionTimeoutMs();
        checkArgument(this.config.getNamespaceLockTimeoutUnit().toMillis(this.config.getNamespaceLockTimeout()) > sessionTimeoutMs,
                        "Namespace lock timeout must be greater than the Zookeeper session timeout of %s ms", sessionTimeoutMs);
    }

    /**
     * Initialize the executor that handles publishing POJO updates.
     */
    private void initPublishExecutor() {
        log.debug("Creating pojo publish executor");
        // Create an executor that runs 1 task, and keeps at most 1 in the queue. If a 3rd task arrives, the one in the queue is discarded for the
        // new one. If a bunch of reloads occur, we are only interested in supplying listeners with the latest reload attempt.
        // @formatter:off
        this.publishExecutor = new ThreadPoolExecutor(
                        1, // Use a core pool size of 1.
                        1, // The maximum pool size is 1.
                        0L, TimeUnit.MILLISECONDS, // Keep alive time of 1 ms for idle threads.
                        new ArrayBlockingQueue<>(1), // Only allow 1 task to be queued at a time.
                        new ThreadPoolExecutor.DiscardOldestPolicy()); // If a new task is submitted, discard any task present in the queue.
        // @formatter:on
    }

    /**
     * Initialize the file reader, loading any configured Hadoop configuration.
     */
    private void initFileReader() {
        try {
            this.fileReader = new FileContentReader(config.getHdfsConfigUrls(), this.config.getHttpConnectionTimeout(),
                            this.config.getHttpConnectionTimeoutUnit(), this.config.getHttpRequestTimeout(), this.config.getHttpRequestTimeoutUnit());
        } catch (Exception e) {
            log.error("Failed to initialize file reader", e);
            throw new RuntimeException("Failed to initialize file reader", e);
        }
    }

    /**
     * Initialize the Zookeeper client.
     */
    private void initZkClient() {
        log.debug("Creating Zookeeper client with namespace {} and client connect timeout of {} {} using client builder {}", this.config.getNamespace(),
                        this.config.getZkClientConnectTimeout(), this.config.getZkClientConnectTimeoutUnit(), this.config.getZkClientBuilder());
        try {
            // @formatter:off
            this.zkClient = this.config.getZkClientBuilder()
                            .duplicate()
                            .setNamespace(this.config.getNamespace())
                            .buildAndStart(this.config.getZkClientConnectTimeout(), this.config.getZkClientConnectTimeoutUnit());
            // @formatter:on
        } catch (Exception e) {
            log.error("Failed to initialize Zookeeper client", e);
            throw new RuntimeException("Failed to initialize Zookeeper client", e);
        }

        // Track the connection state so that reloads can be skipped while disconnected. The client is already connected at this point, so the
        // initial state is read after registering the listener to avoid missing a state change in between.
        this.zkClient.getConnectionStateListenable().addListener(connectionStateListener);
        this.zkConnected.set(this.zkClient.getZookeeperClient().isConnected());
    }

    /**
     * Initialize the Zookeeper caches, and wait for them to finish their initial load.
     */
    private void initZkCaches() throws InterruptedException {
        log.debug("Initializing Zookeeper caches");
        CountDownLatch cachesInitialized = new CountDownLatch(2);
        this.pathCache = startCache(NODE_PATH, createPathCacheListener(cachesInitialized));
        this.triggerCache = startCache(NODE_TRIGGER, createTriggerCacheListener(cachesInitialized));

        // Ensure the caches are initialized before marking the publisher as ready.
        if (!cachesInitialized.await(this.config.getZkCacheInitializationTimeout(), this.config.getZkCacheInitializationTimeoutUnit())) {
            log.error("Failed to initialize Zookeeper caches within {} {}", this.config.getZkCacheInitializationTimeout(),
                            this.config.getZkCacheInitializationTimeoutUnit());
            throw new IllegalStateException("Failed to initialize path and trigger caches within " + this.config.getZkCacheInitializationTimeout() + " "
                            + this.config.getZkCacheInitializationTimeoutUnit());
        }
    }

    /**
     * Create and start a new {@link CuratorCache} that will watch for events concerning the given node, and supply them to the given listener.
     *
     * @param node
     *            the node
     * @param cacheListener
     *            the listener
     * @return the started cache
     */
    private CuratorCache startCache(String node, CuratorCacheListener cacheListener) {
        log.debug("Creating Zookeeper cache to watch the {} node", node);
        CuratorCache cache = CuratorCache.build(zkClient, node, CuratorCache.Options.SINGLE_NODE_CACHE);
        cache.listenable().addListener(cacheListener);
        cache.start();
        return cache;
    }

    /**
     * Create and return a {@link CuratorCacheListener} that will listen for creations and modifications of the node {@code <namespace>/path}, and trigger a
     * configuration reload if the updated {@code <namespace>/path} node has non-empty data. The listener will also count down the given latch when its wrapping
     * {@link CuratorCache} is initialized.
     *
     * @param initLatch
     *            a latch to count down when an initialized event is received by the listener
     * @return the cache listener
     */
    private CuratorCacheListener createPathCacheListener(CountDownLatch initLatch) {
        // @formatter:off
        return CuratorCacheListener.builder()
                        .afterInitialized() // Ignore any events that occurred before the cache was initialized.
                        .forInitialized(initLatch::countDown) // Indicate when the cache is initialized.
                        .forCreates((node) -> {
                            byte[] data = node.getData();
                            // Only trigger a reload attempt if the data is not empty.
                            if (data != null && data.length > 0) {
                                publishExecutor.execute(()-> reloadAndPublish(PublishCause.PATH_NODE_CREATED));
                            }
                        })
                        .forChanges((oldNode, newNode) -> {
                            byte[] newData = newNode.getData();
                            // Only trigger a reload attempt if the data is not empty.
                            if(newData != null && newData.length > 0) {
                                publishExecutor.execute(()-> reloadAndPublish(PublishCause.PATH_NODE_MODIFIED));
                            }

                        }).build();
        // @formatter:on
    }

    /**
     * Create and return a {@link CuratorCacheListener} that will listen for creations, modifications, and deletions of the node {@code /trigger}, and trigger a
     * configuration reload. The listener will also count down the given latch when its wrapping {@link CuratorCache} is initialized.
     *
     * @param initLatch
     *            a latch to count down when an initialized event is received by the listener
     */
    private CuratorCacheListener createTriggerCacheListener(CountDownLatch initLatch) {
        // @formatter:off
        return CuratorCacheListener.builder()
                        .afterInitialized() // Ignore any events that occurred before the cache was initialized.
                        .forInitialized(initLatch::countDown) // Indicate when the cache is initialized.
                        .forCreates((node) -> publishExecutor.execute(()-> reloadAndPublish(PublishCause.TRIGGER_NODE_CREATED)))
                        .forChanges((oldNode, newNode) -> publishExecutor.execute(() -> reloadAndPublish(PublishCause.TRIGGER_NODE_MODIFIED)))
                        .forDeletes((node) -> publishExecutor.execute(() -> reloadAndPublish(PublishCause.TRIGGER_NODE_DELETED)))
                        .build();
        // @formatter:on
    }

    /**
     * Initialize the paths for the latest attempt node and the namespace lock node for the current server.
     */
    private void initAttemptNodePaths() {
        String serverAttemptsPath;
        try {
            serverAttemptsPath = NODE_ATTEMPTS + "/" + InetAddress.getLocalHost().getHostAddress();
        } catch (Exception e) {
            throw new RuntimeException("Failed to determine node path to store latest attempt for current server", e);
        }
        latestAttemptNodePath = serverAttemptsPath + NODE_LATEST;
        lockNodePath = serverAttemptsPath + NODE_LOCK;
        log.debug("POJO publish attempts for current server will be stored under {}", latestAttemptNodePath);
    }

    /**
     * Acquire the namespace lock for the current server by creating the ephemeral node {@link #lockNodePath}. If the node is held by another session, wait up
     * to the configured namespace lock timeout for it to be deleted.
     *
     * @throws IllegalStateException
     *             if the lock is not released by the other session within the timeout
     */
    private void acquireLock() throws Exception {
        log.debug("Acquiring namespace lock {}", lockNodePath);
        long timeoutNanos = this.config.getNamespaceLockTimeoutUnit().toNanos(this.config.getNamespaceLockTimeout());
        long deadline = System.nanoTime() + timeoutNanos;
        while (true) {
            if (tryAcquireLock(zkClient)) {
                lockHeld.set(true);
                log.debug("Acquired namespace lock {}", lockNodePath);
                return;
            }
            // Watch the lock node so that we are notified when it is deleted. The watcher fires on any change to the node, after which we try again.
            CountDownLatch changed = new CountDownLatch(1);
            Stat stat = zkClient.checkExists().usingWatcher((Watcher) event -> changed.countDown()).forPath(lockNodePath);
            if (stat == null) {
                continue;
            }
            long remaining = deadline - System.nanoTime();
            if (remaining <= 0 || !changed.await(remaining, TimeUnit.NANOSECONDS)) {
                throw new IllegalStateException("Namespace " + this.config.getNamespace() + " is in use by another publisher for this server, lock node "
                                + lockNodePath + " was not released within " + this.config.getNamespaceLockTimeout() + " "
                                + this.config.getNamespaceLockTimeoutUnit());
            }
        }
    }

    /**
     * Attempt to create the ephemeral lock node {@link #lockNodePath} with the given client.
     *
     * @param client
     *            the client
     * @return true if the node is held by the client's session, or false if it is held by another session
     */
    private boolean tryAcquireLock(CuratorFramework client) throws Exception {
        try {
            client.create().creatingParentContainersIfNeeded().withMode(CreateMode.EPHEMERAL).forPath(lockNodePath);
            return true;
        } catch (KeeperException.NodeExistsException e) {
            // The node may have been created by this session, e.g. if a previous creation succeeded but its response was lost.
            Stat stat = client.checkExists().forPath(lockNodePath);
            return stat != null && stat.getEphemeralOwner() == client.getZookeeperClient().getZooKeeper().getSessionId();
        }
    }

    /**
     * Check whether the namespace lock is held by the given client's session, re-acquiring it if it was released, and update {@link #lockHeld}. Errors are
     * logged rather than thrown.
     *
     * @param client
     *            the client
     */
    private void checkLock(CuratorFramework client) {
        String path = this.lockNodePath;
        if (path == null) {
            // The publisher has not been set up, or has been shut down.
            return;
        }
        try {
            boolean held = tryAcquireLock(client);
            lockHeld.set(held);
            if (!held) {
                log.error("Namespace lock {} is held by another publisher for this server, reloads will be skipped until it is released", path);
            }
        } catch (Exception e) {
            lockHeld.set(false);
            log.error("Failed to check namespace lock {}, reloads will be skipped until it is re-acquired", path, e);
        }
    }

    /**
     * Clean up resources used by this {@link ZkPojoPublisherImpl}. Performs the following tasks:
     * <ul>
     * <li>Close the curator caches for the nodes {@value #NODE_PATH} and {@value #NODE_TRIGGER}.</li>
     * <li>Shut down the executor service that executes reload tasks.</li>
     * <li>Closes the Zookeeper client, which releases the namespace lock.</li>
     * <li>Clear the listener list.</li>
     * </ul>
     */
    public void shutdown() {
        log.debug("Shutting down");
        lock.lock();
        try {
            this.ready.set(false);

            log.debug("Closing Zookeeper caches");
            close(this.pathCache);
            this.pathCache = null;
            close(this.triggerCache);
            this.triggerCache = null;

            closePublishExecutor();
            closeZkClient();
            this.listeners.clear();
            this.fileReader = null;
            this.latestAttemptNodePath = null;
            this.lockNodePath = null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Close the given Zookeeper cache.
     */
    private void close(CuratorCache cache) {
        if (cache != null) {
            try {
                cache.close();
            } catch (Exception e) {
                log.error("Error closing Zookeeper cache", e);
            }
        }
    }

    /**
     * Close the POJO publish executor.
     */
    private void closePublishExecutor() {
        if (this.publishExecutor != null) {
            log.debug("Shutting down publish executor");
            try {
                ThreadUtils.shutdownAndWait(this.publishExecutor, 1, TimeUnit.MINUTES);
            } catch (Exception e) {
                log.error("Executor did not terminate within 1 minute");
            }
            this.publishExecutor = null;
        }
    }

    /**
     * Close the Zookeeper client.
     */
    private void closeZkClient() {
        if (this.zkClient != null) {
            log.debug("Closing Zookeeper client");
            try {
                this.zkClient.getConnectionStateListenable().removeListener(connectionStateListener);
                this.zkClient.close();
            } catch (Exception e) {
                log.error("Error closing Zookeeper client", e);
            } finally {
                this.zkClient = null;
                this.zkConnected.set(false);
                // Closing the client ends its session, which deletes the lock node.
                this.lockHeld.set(false);
            }
        }
    }

    /**
     * Trigger a POJO reload. If a POJO is reloaded, it will be provided to any listeners configured for this {@link ZkPojoPublisherImpl}. Any exception that
     * occurs is logged rather than thrown so that the publish executor's worker thread is released normally. If the Zookeeper client is not connected, the
     * reload is skipped and no attempt is recorded. Package-private for testing.
     *
     * @param publishCause
     *            the triggering cause
     */
    void reloadAndPublish(PublishCause publishCause) {
        log.debug("Reload triggered by {}", publishCause);

        // Obtain the reload lock.
        lock.lock();
        try {
            // Skip the reload if not connected to Zookeeper, rather than blocking on Zookeeper operations until they time out while holding the lock.
            if (!zkConnected.get()) {
                log.warn("Not connected to Zookeeper, skipping reload of {} triggered by {}", pojoClass.getName(), publishCause);
                return;
            }

            // Skip the reload if the namespace lock is not held, since another publisher for this server may be using the namespace. Try to re-acquire it
            // first, in case it was released since it was last checked.
            if (!lockHeld.get()) {
                checkLock(zkClient);
                if (!lockHeld.get()) {
                    log.warn("Namespace lock not held, skipping reload of {} triggered by {}", pojoClass.getName(), publishCause);
                    return;
                }
            }

            Instant attemptTime = Instant.now();
            // Attempt to load a new POJO instance.
            PublishPojo<T> result = getPojoFromZk();

            // If we successfully loaded a POJO, pass it to any listeners registered with this publisher.
            if (result.getStatus() == PublishStatus.SUCCESS) {
                List<PublishError> listenerErrors = publishToListeners(result.getPojo());
                if (!listenerErrors.isEmpty()) {
                    result = PublishPojo.listenerErrors(result.getPojo(), listenerErrors);
                }
            }

            log.debug("Update of {} completed with attemptTime={}, trigger={}, status={}, errors={}", pojoClass.getName(), attemptTime, publishCause,
                            result.getStatus(), result.getErrors());

            // Update the attempt nodes for the latest attempt.
            updateAttemptNode(new PublishAttempt(attemptTime.toEpochMilli(), publishCause, result.getStatus(), result.getErrors()));
        } catch (Exception e) {
            // Log the exception rather than throwing it. A thrown exception would be uncaught on the publish executor's worker thread, terminating it.
            log.error("Failed to load instance of {} after reload triggered by {}", pojoClass.getName(), publishCause, e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Supply the given POJO to all registered listeners.
     *
     * @param pojo
     *            the POJO
     * @return the errors thrown by any listeners, possibly empty
     */
    private List<PublishError> publishToListeners(T pojo) {
        List<PublishError> listenerErrors = new ArrayList<>();
        if (listeners.isEmpty()) {
            log.debug("No listeners registered to be supplied updates");
            return listenerErrors;
        }
        log.debug("Supplying pojo update to listeners");
        for (ZkPojoListener listener : listeners) {
            try {
                listener.publish(pojo);
            } catch (Throwable t) {
                // If an exception is thrown by a listener, log it and record it in the status.
                log.error("Exception thrown by listener {} when provided updated instance of {}", listener.getClass().getName(), pojoClass.getName(), t);
                listenerErrors.add(PublishError.of("Exception thrown by listener " + listener.getClass().getName(), t));
            }
        }
        log.debug("Supplied pojo update to all listeners");
        return listenerErrors;
    }

    /**
     * Update the data of the latest attempt node, creating it if needed.
     *
     * @param attempt
     *            the attempt
     */
    private void updateAttemptNode(PublishAttempt attempt) throws Exception {
        try {
            byte[] data = jsonMapper.writeValueAsBytes(attempt);
            Stat stat = zkClient.checkExists().forPath(latestAttemptNodePath);
            if (stat != null) {
                zkClient.setData().forPath(latestAttemptNodePath, data);
            } else {
                zkClient.create().creatingParentsIfNeeded().forPath(latestAttemptNodePath, data);
            }
        } catch (Exception e) {
            log.error("Failed to record attempt {} to Zookeeper", attempt, e);
            throw e;
        }
    }

    /**
     * Attempt to load a new POJO from the path specified in the data of the node {@value NODE_PATH} under the zookeeper namespace configured for this
     * {@link ZkPojoPublisherImpl}. The path may point to an http, hdfs, or local file. Note that an invocation of this method will not result in the pojo being
     * supplied to any listeners, nor will the attempt result be recorded to Zookeeper.
     *
     * @return the result
     * @throws Exception
     *             if an error occurs while reading the node {@value NODE_PATH}
     */
    private PublishPojo<T> getPojoFromZk() throws Exception {
        log.debug("Attempting to load new instance of {} from filepath in {}", pojoClass.getName(), NODE_PATH);

        // Fetch the path from the path node.
        byte[] pathBytes;
        try {
            pathBytes = zkClient.getData().forPath(NODE_PATH);
        } catch (KeeperException.NoNodeException e) {
            log.debug("Node {} does not exist, skipping reload", NODE_PATH);
            return PublishPojo.error("Node does not exist: " + NODE_PATH);
        }

        // Verify we have a non-blank path.
        if (pathBytes == null) {
            log.debug("Node {} does not have any data, skipping reload", NODE_PATH);
            return PublishPojo.error("File path not set in data for node " + NODE_PATH);
        }

        String path = new String(pathBytes, StandardCharsets.UTF_8);
        if (path.isBlank()) {
            log.debug("Node {} does not have a non-blank filepath, skipping reload", NODE_PATH);
            return PublishPojo.error("Blank filepath set in data for node " + NODE_PATH);
        }

        // Trim the path of any leading/trailing whitespace.
        path = path.trim();

        // Read the contents of the file.
        byte[] contents;
        try {
            contents = fileReader.read(path);
        } catch (NoSuchFileException | FileNotFoundException e) {
            // NoSuchFileException is thrown for local files, and FileNotFoundException is thrown for URLs and HDFS files.
            log.error("Failed to read contents from file {}", path, e);
            return PublishPojo.error("File not found: " + path, e);
        } catch (Exception e) {
            log.error("Failed to read contents from file {}", path, e);
            return PublishPojo.error("Failed to read contents from file " + path + ": " + e.getMessage(), e);
        }

        // Deserialize the contents using the mapper for the detected format (XML, JSON, YAML).
        try {
            return PublishPojo.success(deserializer.deserialize(contents));
        } catch (PojoDeserializer.UnsupportedFormatException e) {
            log.debug("File {} could not be detected as XML, JSON, or YAML, skipping reload", path);
            return PublishPojo.error("File " + path + " must be XML, JSON, or YAML");
        } catch (Exception e) {
            log.error("Failed to deserialize file {} to a {}", path, pojoClass.getName(), e);
            return PublishPojo.error("Failed to deserialize file to a " + pojoClass.getName(), e);
        }
    }

    @Override
    public CloseableListener createListener(Consumer<T> consumer) {
        ZkPojoListener listener = new ZkPojoListener(consumer);
        this.listeners.add(listener);
        return listener;
    }

    /**
     * Return a snapshot of the listeners currently registered with this publisher. Package-private for testing.
     *
     * @return the registered listeners
     */
    List<CloseableListener> getListeners() {
        return List.copyOf(this.listeners);
    }

    /**
     * Return whether the Zookeeper client is currently connected to Zookeeper. Package-private for testing.
     *
     * @return true if connected, or false otherwise
     */
    boolean getZkConnected() {
        return this.zkConnected.get();
    }

    /**
     * Return whether the namespace lock is currently held. Package-private for testing.
     *
     * @return true if held, or false otherwise
     */
    boolean isLockHeld() {
        return this.lockHeld.get();
    }

    /**
     * A {@link CloseableListener} implementation that will pass along POJO updates to the internal consumer unless it is closed. Closing the listener removes
     * it from {@link #listeners}.
     */
    private class ZkPojoListener implements CloseableListener {

        private final AtomicBoolean closed = new AtomicBoolean(Boolean.FALSE);
        private final Consumer<T> consumer;

        ZkPojoListener(Consumer<T> consumer) {
            this.consumer = consumer;
        }

        void publish(T update) {
            // A listener closed during a publish attempt may still be reached by an iteration that started before it was removed.
            if (!isClosed()) {
                consumer.accept(update);
            }
        }

        @Override
        public boolean isClosed() {
            return closed.get();
        }

        @Override
        public void close() {
            this.closed.set(Boolean.TRUE);
            listeners.remove(this);
        }
    }
}
