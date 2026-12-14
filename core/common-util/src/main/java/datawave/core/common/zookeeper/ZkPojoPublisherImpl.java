package datawave.core.common.zookeeper;

import static com.google.common.base.Preconditions.checkArgument;
import static com.google.common.base.Preconditions.checkNotNull;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.function.Supplier;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.cache.CuratorCache;
import org.apache.curator.framework.recipes.cache.CuratorCacheListener;
import org.apache.curator.framework.state.ConnectionStateListener;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.format.DataFormatDetector;
import com.fasterxml.jackson.core.format.DataFormatMatcher;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.dataformat.xml.XmlMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;

import datawave.concurrent.ThreadUtils;

/**
 * A publisher that can be triggered to deserialize and publish updates of a configured class to listeners. The publisher leverages Zookeeper and is triggered
 * by changes to Zookeeper nodes. The publisher will be triggered to reload an instance of the configured object when:
 * <ul>
 * <li>The node {@code /<namespace>/path} is created or modified with non-empty data.</li>
 * <li>The node {@code /<namespace>/trigger} is created, modified, or deleted.</li>
 * </ul>
 * Upon receiving a trigger event, the publisher will attempt to read and deserialize an instance of the configured class from the filepath stored in the data
 * of the node {@code /<namespace>/path}. The filepath is expected to be XML, JSON, or YAML, and must conform to one of the following URI schemes:
 * <ul>
 * <li>A URL: {@code http://path/to/file} or {@code https://path/to/file}.</li>
 * <li>An HDFS file: {@code hdfs://path/to/file}.</li>
 * <li>A local file: {@code file://path/to/file} or {@code /path/to/file}.</li>
 * </ul>
 * If an instance of the class is successfully deserialized from the file, it will be validated against any configured object validators. Afterward it will be
 * provided to all listeners that have subscribed to the publisher via {@link ZkPojoPublisherImpl#createListener(Consumer)}. The status of any triggered attempt
 * will be recorded under the node {@code /<namespace>/attempts/<serverIpAddress>/latest}. The data of the node will contain a {@link PublishAttempt} as JSON.
 * The data will always reflect the latest reload attempt.
 *
 * <p>
 * <strong>NOTE:</strong> It is crucial that separate {@link ZkPojoPublisherImpl} instances on the same server are created with unique namespaces in order to
 * prevent the same {@code /<namespace>/attempts/<serverIpAddress>} node and its children from being modified by multiple publishers.
 */
public class ZkPojoPublisherImpl<T> implements ZkPojoPublisher<T> {

    protected final Logger log = LoggerFactory.getLogger(this.getClass());

    public static final String NODE_PATH = "/path";
    public static final String NODE_TRIGGER = "/trigger";
    public static final String NODE_ATTEMPTS = "/attempts";
    public static final String NODE_LATEST = "/latest";

    /**
     * Mapper for JSON files.
     */
    private static final JsonMapper jsonMapper = new JsonMapper();

    /**
     * Mapper for XML files.
     */
    // Ensure the mapper is created with factories that support the StAX2 API.
    // private static final XmlMapper xmlMapper = new XmlMapper(new WstxInputFactory(), new WstxOutputFactory());
    // TODO: remove above if a default XmlMapper works in WildFly 26.
    private static final XmlMapper xmlMapper = new XmlMapper();

    /**
     * Mapper for YAML files.
     */
    private static final YAMLMapper yamlMapper = new YAMLMapper();

    /**
     * Map of format names to the mappers.
     */
    // @formatter:off
    private static final Map<String,ObjectMapper> formatToMapper = Map.of(
                    jsonMapper.getFactory().getFormatName(), jsonMapper,
                    xmlMapper.getFactory().getFormatName(), xmlMapper,
                    yamlMapper.getFactory().getFormatName(), yamlMapper
    );
    // @formatter:on

    /**
     * Helper class to detect the format of a file.
     */
    private static final DataFormatDetector formatDetector = new DataFormatDetector(jsonMapper.getFactory(), xmlMapper.getFactory(), yamlMapper.getFactory());

    /**
     * The publisher configuration.
     */
    private ZkPojoPublisherConfiguration config;

    /**
     * The POJO type.
     */
    private final Class<T> pojoClass;

    /**
     * The finalized path for the node {@code <namespace>/attempts/<serverIpAddress>/latest}
     */
    private String latestAttemptNodePath;

    /**
     * The hadoop configuration for reading files from HDFS.
     */
    private Configuration hadoopConfig;

    /**
     * The listeners that should be supplied with new objects after successful reloads.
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
     * A boolean that will be set to true when {@link #pathCache} is initialized.
     */
    private final AtomicBoolean pathCacheInitialized = new AtomicBoolean(false);

    /**
     * A boolean that will be set to true when {@link #triggerCache} is initialized.
     */
    private final AtomicBoolean triggerCacheInitialized = new AtomicBoolean(false);

    /**
     * The lock that must be obtained by {@link #setup()} or {@link #shutdown()}, or by any task calling {@link #reloadAndPublish(Trigger)} in order to perform
     * a reload.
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
     * operations until they time out.
     */
    private final ConnectionStateListener connectionStateListener = (client, newState) -> {
        boolean isConnected = newState.isConnected();
        zkConnected.set(isConnected);
        if (isConnected) {
            log.info("Zookeeper connection state changed to {}", newState);
        } else {
            log.warn("Zookeeper connection state changed to {}, reloads will be skipped until reconnected", newState);
        }
    };

    /**
     * An executor that runs 1 task, and keeps at most 1 in the queue. If a 3rd task arrives, the one in the queue is discarded for the new one. If a bunch of
     * reloads occur, we are only interested in supplying listeners with the latest reload attempt.
     */
    private ThreadPoolExecutor publishExecutor;

    /**
     * An executor that will periodically remove listeners from {@link #listeners} that are closed.
     */
    private ScheduledExecutorService listenerCleanupExecutor;

    public ZkPojoPublisherImpl(Class<T> pojoClass) {
        checkNotNull(pojoClass, "pojo class must not be null");
        this.pojoClass = pojoClass;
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
     * Initialize this {@link ZkPojoPublisherImpl}, starting up internal resources.
     */
    public void setup() {
        lock.lock();
        try {
            log.debug("Setting up with pojoClass={}, configuration={}", pojoClass, config);
            // Avoid potentially starting the client and caches multiple times if they are already started.
            if (!ready.get()) {
                validateConfig();
                initPojoPublishExecutor();
                initHadoopConfig();
                initZkClient();
                initZkCaches();
                initLatestAttemptNodePath();
                initListenerCleanupExecutor();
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
        lock.lock();
        try {
            checkNotNull(this.config, "Pojo publisher configuration cannot be null");
            checkArgument(!StringUtils.isBlank(this.config.getNamespace()), "Pojo publisher namespace cannot be null or blank");
            checkNotNull(this.config.getZkClientBuilder(), "Zookeeper client builder cannot be null");
            checkArgument(this.config.getZkClientConnectTimeout() > 0, "Zookeeper client connect timeout must be greater than 0");
            checkNotNull(this.config.getZkClientConnectTimeoutUnit(), "Zookeeper client connect timeout unit cannot be null");
            checkArgument(this.config.getZkCacheInitializationTimeout() > 0, "Zookeeper cache initialization timeout must be greater than 0");
            checkNotNull(this.config.getZkCacheInitializationTimeoutUnit(), "Zookeeper cache initialization timeout unit cannot be null");
            checkArgument(this.config.getListenerCleanupInterval() > 0, "Listener cleanup interval must be greater than 0");
            checkNotNull(this.config.getListenerCleanupIntervalUnit(), "Listener cleanup interval unit cannot be null");
        } finally {
            lock.unlock();
        }
    }

    /**
     * Initialize the executor that handles publishing POJO updates.
     */
    private void initPojoPublishExecutor() {
        lock.lock();
        try {
            if (this.publishExecutor == null) {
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
            } else {
                log.debug("Pojo publish executor already exists, skipping initialization");
            }
        } catch (Exception e) {
            log.error("Failed to initialize pojo publish executor", e);
            closePublishExecutor();
            throw new RuntimeException("Failed to initialize pojo publish executor", e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Initialize the Hadoop configuration.
     */
    private void initHadoopConfig() {
        lock.lock();
        try {
            if (hadoopConfig == null) {
                final String hdfsConfigUrls = config.getHdfsConfigUrls();
                if (hdfsConfigUrls != null && !hdfsConfigUrls.isBlank()) {
                    log.debug("Loading hadoop configurations from URLs {}", hdfsConfigUrls);
                    this.hadoopConfig = new Configuration();
                    for (String url : datawave.util.StringUtils.split(hdfsConfigUrls, ",")) {
                        hadoopConfig.addResource(new URL(url));
                    }
                } else {
                    log.debug("No hadoop configuration URLs provided, skipping initialization");
                }
            } else {
                log.debug("Hadoop configuration already exists, skipping initialization");
            }
        } catch (Exception e) {
            log.error("Failed to load hadoop configurations from URLs '{}'", config.getHdfsConfigUrls(), e);
            throw new RuntimeException("Failed to load hadoop configurations from URLS '" + config.getHdfsConfigUrls() + "'", e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Initialize the Zookeeper client.
     */
    private void initZkClient() {
        lock.lock();
        try {
            if (this.zkClient == null) {
                log.debug("Creating Zookeeper client with namespace {} and client connect timeout of {} {} using client builder {}", this.config.getNamespace(),
                                this.config.getZkClientConnectTimeout(), this.config.getZkClientConnectTimeoutUnit(), this.config.getZkClientBuilder());

                // @formatter:off
                this.zkClient = this.config.getZkClientBuilder()
                                .duplicate()
                                .setNamespace(this.config.getNamespace())
                                .buildAndStart(this.config.getZkClientConnectTimeout(), this.config.getZkClientConnectTimeoutUnit());
                // @formatter:on

                // Track the connection state so that reloads can be skipped while disconnected. The client is already connected at this point, so the
                // initial state is read after registering the listener to avoid missing a state change in between.
                this.zkClient.getConnectionStateListenable().addListener(connectionStateListener);
                this.zkConnected.set(this.zkClient.getZookeeperClient().isConnected());
            } else {
                log.debug("Zookeeper client already exists, skipping initialization");
            }
        } catch (Exception e) {
            log.error("Failed to initialize Zookeeper client", e);
            // If an error occurred, ensure the Zookeeper client is closed to avoid leaking the connection.
            closeZkClient();
            throw new RuntimeException("Failed to initialize Zookeeper client", e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Initialize the Zookeeper caches.
     */
    private void initZkCaches() {
        lock.lock();
        try {
            log.debug("Initializing Zookeeper caches");

            // Create the path cache.
            if (this.pathCache == null) {
                log.debug("Creating Zookeeper cache to watch the {} node", NODE_PATH);
                try {
                    this.pathCache = createCache(NODE_PATH, zkClient, () -> createPathCacheListener(pathCacheInitialized));
                    this.pathCache.start();
                } catch (Exception e) {
                    log.error("Error occurred when creating the Zookeeper cache to watch the {} node", NODE_PATH, e);
                    throw new RuntimeException("Failed to create Zookeeper cache to watch the " + NODE_PATH + " node", e);
                }
            } else {
                log.debug("Zookeeper cache for the {} node already exists, skipping initialization", NODE_PATH);
            }

            // Create the trigger cache.
            if (this.triggerCache == null) {
                log.debug("Creating Zookeeper cache to watch the {} node", NODE_TRIGGER);
                try {
                    this.triggerCache = createCache(NODE_TRIGGER, zkClient, () -> createTriggerCacheListener(triggerCacheInitialized));
                    this.triggerCache.start();
                } catch (Exception e) {
                    log.error("Error occurred when creating the Zookeeper cache to watch the {} node", NODE_TRIGGER, e);
                    throw new RuntimeException("Failed to create the Zookeeper cache to watch the " + NODE_TRIGGER + " node", e);
                }
            } else {
                log.debug("Zookeeper cache for the {} node already exists, skipping initialization", NODE_TRIGGER);
            }

            // Ensure the caches are initialized before marking the publisher as ready.
            boolean cachesInitialized;
            try {
                cachesInitialized = ThreadUtils.blockUntil(this.config.getZkCacheInitializationTimeout(), this.config.getZkCacheInitializationTimeoutUnit(),
                                500L, TimeUnit.MILLISECONDS, () -> pathCacheInitialized.get() && triggerCacheInitialized.get());
            } catch (Exception e) {
                log.error("Error occurred while waiting for Zookeeper caches to initialize", e);
                throw new RuntimeException("Error occurred while waiting for Zookeeper caches to initialize", e);
            }

            if (!cachesInitialized) {
                log.error("Failed to initialize Zookeeper caches within {} {}", this.config.getZkCacheInitializationTimeout(),
                                this.config.getZkCacheInitializationTimeoutUnit());
                throw new IllegalStateException("Failed to initialize path and trigger caches within " + this.config.getZkCacheInitializationTimeout() + " "
                                + this.config.getZkCacheInitializationTimeoutUnit());
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Create and return a new {@link CuratorCache} that will watch for events concerning the given node, and supply them to the listener returned by the
     * listener supplier.
     *
     * @param node
     *            the node
     * @param listenerSupplier
     *            the listener supplier
     * @return the new cache
     */
    private CuratorCache createCache(String node, CuratorFramework client, Supplier<CuratorCacheListener> listenerSupplier) {
        try {
            CuratorCache cache = CuratorCache.build(client, node, CuratorCache.Options.SINGLE_NODE_CACHE);
            // Add the desired listeners to the cache.
            CuratorCacheListener cacheListener = listenerSupplier.get();
            cache.listenable().addListener(cacheListener);
            return cache;
        } catch (Exception e) {
            log.error("Failed to create curator cache for path node {}", node, e);
            throw new RuntimeException("Failed to create curator cache for path " + node, e);
        }
    }

    /**
     * Create and return a {@link CuratorCacheListener} that will listen for creations and modifications of the node {@code <namespace>/path}, and trigger a
     * configuration reload if the updated {@code <namespace>/path} node has non-empty data. The listener will also set the given boolean to true when its
     * wrapping {@link CuratorCache} is initialized.
     *
     * @param initFlag
     *            a flag to set to true when an initialized event is received by the listener
     * @return the cache listener
     */
    private CuratorCacheListener createPathCacheListener(AtomicBoolean initFlag) {
        // @formatter:off
        return CuratorCacheListener.builder()
                        .afterInitialized() // Ignore any events that occurred before the cache was initialized.
                        .forInitialized(() -> initFlag.set(true)) // Indicate when the cache is initialized.
                        .forCreates((node) -> {
                            byte[] data = node.getData();
                            // Only trigger a reload attempt if the data is not empty.
                            if (data != null && data.length > 0) {
                                publishExecutor.execute(()-> reloadAndPublish(Trigger.PATH_NODE_CREATED));
                            }
                        })
                        .forChanges((oldNode, newNode) -> {
                            byte[] newData = newNode.getData();
                            // Only trigger a reload attempt if the data is not empty.
                            if(newData != null && newData.length > 0) {
                                publishExecutor.execute(()-> reloadAndPublish(Trigger.PATH_NODE_MODIFIED));
                            }

                        }).build();
        // @formatter:on
    }

    /**
     * Create and return a {@link CuratorCacheListener} that will listen for creations, modifications, and deletions of the node {@code /trigger}, and trigger a
     * configuration reload. The listener will also set the given boolean to true when its wrapping {@link CuratorCache} is initialized.
     *
     * @param initFlag
     *            a flag to set to true when an initialized event is received by the listener
     */
    private CuratorCacheListener createTriggerCacheListener(AtomicBoolean initFlag) {
        // @formatter:off
        return CuratorCacheListener.builder()
                        .afterInitialized() // Ignore any events that occurred before the cache was initialized.
                        .forInitialized(() -> initFlag.set(true)) // Indicate when the cache is initialized.
                        .forCreates((node) -> publishExecutor.execute(()-> reloadAndPublish(Trigger.TRIGGER_NODE_CREATED)))
                        .forChanges((oldNode, newNode) -> publishExecutor.execute(() -> reloadAndPublish(Trigger.TRIGGER_NODE_MODIFIED)))
                        .forDeletes((node) -> publishExecutor.execute(() -> reloadAndPublish(Trigger.TRIGGER_NODE_DELETED)))
                        .build();
        // @formatter:on
    }

    /**
     * Initialize the executor that handles cleaning up closed listeners.
     */
    private void initListenerCleanupExecutor() {
        lock.lock();
        try {
            if (listenerCleanupExecutor == null) {
                try {
                    log.debug("Creating listener cleanup executor that will remove closed listeners every {} {}", this.config.getListenerCleanupInterval(),
                                    this.config.getListenerCleanupIntervalUnit());
                    listenerCleanupExecutor = Executors.newSingleThreadScheduledExecutor();
                    listenerCleanupExecutor.scheduleAtFixedRate(() -> listeners.removeIf(ZkPojoListener::isClosed), this.config.getListenerCleanupInterval(),
                                    this.config.getListenerCleanupInterval(), this.config.getListenerCleanupIntervalUnit());

                } catch (Exception e) {
                    log.error("Failed to initialize listener cleanup executor", e);
                    closeListenerCleanupExecutor();
                    throw new RuntimeException("Failed to initialize listener cleanup executor", e);
                }
            } else {
                log.debug("Listener cleanup executor already created, skipping initialization");
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Initialize the base path for the latest attempt node.
     */
    private void initLatestAttemptNodePath() {
        lock.lock();
        try {
            if (latestAttemptNodePath == null) {
                try {
                    String serverIpAddress = InetAddress.getLocalHost().getHostAddress();
                    latestAttemptNodePath = NODE_ATTEMPTS + "/" + serverIpAddress + NODE_LATEST;
                } catch (Exception e) {
                    throw new RuntimeException("Failed to determine node path to store latest attempt for current server", e);
                }
            }
            log.debug("POJO publish attempts for current server will be stored under {}", latestAttemptNodePath);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Clean up resources used by this {@link ZkPojoPublisherImpl}. Performs the following tasks:
     * <ul>
     * <li>Close the curator caches for the nodes {@value #NODE_PATH} and @value #NODE_TRIGGER}.</li>
     * <li>Closes the Zookeeper client.</li>
     * <li>Shut down the executor service that executes reload tasks.</li>
     * <li>Clear the listener list.</li>
     * </ul>
     */
    public void shutdown() {
        log.debug("Shutting down");
        lock.lock();
        try {
            this.ready.set(false);
            closeZkCaches();
            closePublishExecutor();
            closeZkClient();
            closeListenerCleanupExecutor();

            try {
                this.listeners.clear();
            } catch (Exception e) {
                log.warn("Failed to clear listeners", e);
            }

            this.hadoopConfig = null;
            this.latestAttemptNodePath = null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Close the Zookeeper caches.
     */
    private void closeZkCaches() {
        lock.lock();
        try {
            log.debug("Closing Zookeeper cache for node {}", NODE_PATH);
            this.pathCacheInitialized.set(false);
            close(this.pathCache);
            this.pathCache = null;

            log.debug("Closing Zookeeper cache for node {}", NODE_TRIGGER);
            this.triggerCacheInitialized.set(false);
            close(this.triggerCache);
            this.triggerCache = null;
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
        lock.lock();
        try {
            log.debug("Shutting down publish executor");
            shutdown(this.publishExecutor);
            this.publishExecutor = null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Close the Zookeeper client.
     */
    private void closeZkClient() {
        lock.lock();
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
            lock.unlock();
        }
    }

    /**
     * Close the listener cleanup executor.
     */
    private void closeListenerCleanupExecutor() {
        lock.lock();
        try {
            log.debug("Shutting down listener cleanup executor");
            shutdown(this.listenerCleanupExecutor);
            this.listenerCleanupExecutor = null;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Shutdown the given executor service.
     */
    private void shutdown(ExecutorService executor) {
        if (executor != null) {
            try {
                ThreadUtils.shutdownAndWait(executor, 1, TimeUnit.MINUTES);
            } catch (Exception e) {
                log.error("Executor did not terminate within 1 minute");
            }
        }
    }

    /**
     * Trigger a POJO reload. If a POJO is reloaded, it will be provided to any listeners configured for this {@link ZkPojoPublisherImpl}. Any exception that
     * occurs is logged rather than thrown so that the publish executor's worker thread is released normally. If the Zookeeper client is not connected, the
     * reload is skipped and no attempt is recorded. Package-private for testing.
     *
     * @param trigger
     *            the triggering cause
     */
    void reloadAndPublish(Trigger trigger) {
        log.debug("Reload triggered by {}", trigger);

        // Obtain the reload lock.
        lock.lock();
        try {
            // Skip the reload if not connected to Zookeeper, rather than blocking on Zookeeper operations until they time out while holding the lock.
            if (!zkConnected.get()) {
                log.warn("Not connected to Zookeeper, skipping reload of {} triggered by {}", pojoClass.getName(), trigger);
                return;
            }

            Instant attemptTime = Instant.now();
            // Attempt to load a new POJO instance.
            PojoResult<T> result = getPojoFromZk();

            // If we successfully loaded a valid listener, pass it to any listeners registered with this updater.
            if (result.getStatus() == Status.SUCCESS) {
                if (!listeners.isEmpty()) {
                    List<Error> listenerErrors = new ArrayList<>();
                    log.debug("Supplying pojo update to listeners");
                    for (ZkPojoListener listener : listeners) {
                        try {
                            listener.publish(result.getPojo());
                        } catch (Throwable t) {
                            // If an exception is thrown by a listener, log it and record it in the status.
                            log.error("Exception thrown by listener {} when provided updated instance of {}", listener.getClass().getName(),
                                            pojoClass.getName(), t);
                            listenerErrors.add(Error.of("Exception thrown by listener " + listener.getClass().getName(), t));
                        }
                    }
                    log.debug("Supplied pojo update to all listeners");
                    if (!listenerErrors.isEmpty()) {
                        result = PojoResult.listenerErrors(result.getTime(), result.getPojo(), listenerErrors);
                    }
                } else {
                    log.debug("No listeners registered to be supplied updates");
                }
            }

            log.debug("Update of {} completed with attemptTime={}, trigger={}, status={}, errors={}", pojoClass.getName(), attemptTime, trigger,
                            result.getStatus(), result.getErrors());

            // Update the attempt nodes for the latest attempt.
            updateAttemptNode(attemptTime, trigger, result.getStatus(), result.getErrors());
        } catch (Exception e) {
            // Log the exception rather than throwing it. A thrown exception would be uncaught on the publish executor's worker thread, terminating it.
            log.error("Failed to load instance of {} after reload triggered by {}", pojoClass.getName(), trigger, e);
        } finally {
            lock.unlock();
        }
    }

    /**
     * Update the data of the latest attempt node, creating it if needed.
     *
     * @param time
     *            the time of the attempt
     * @param trigger
     *            the cause of the attempt
     * @param status
     *            the status of the attempt
     * @param errors
     *            the errors of the attempt
     */
    private void updateAttemptNode(Instant time, Trigger trigger, Status status, List<Error> errors) throws Exception {
        PublishAttempt attempt = new PublishAttempt(time.toEpochMilli(), trigger, status, errors);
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
     */
    private PojoResult<T> getPojoFromZk() {
        log.debug("Attempting to load new instance of {} from filepath in {}", pojoClass.getName(), NODE_PATH);

        Instant attemptTime = Instant.now();
        try {
            // Verify that the path node exists.
            Stat stat = zkClient.checkExists().forPath(NODE_PATH);
            if (stat == null) {
                log.debug("Node {} does not exist, skipping reload", NODE_PATH);
                return PojoResult.error(attemptTime, "Node does not exist: " + NODE_PATH);
            }

            // Fetch the path from the path node.
            byte[] pathBytes = zkClient.getData().forPath(NODE_PATH);

            // Verify we have a non-blank path.
            if (pathBytes == null) {
                log.debug("Node {} does not have any data, skipping reload", NODE_PATH);
                return PojoResult.error(attemptTime, "File path not set in data for node " + NODE_PATH);
            }

            String path = new String(pathBytes, StandardCharsets.UTF_8);
            if (path.isBlank()) {
                log.debug("Node {} does not have a non-blank filepath, skipping reload", NODE_PATH);
                return PojoResult.error(attemptTime, "Blank filepath set in data for node " + NODE_PATH);
            }

            // Trim the path of any leading/trailing whitespace.
            path = path.trim();

            // Read the contents of the file.
            byte[] contents;
            try {
                contents = getFileContents(path);
            } catch (NoSuchFileException | FileNotFoundException e) {
                // NoSuchFileException is thrown for local files, and FileNotFoundException is thrown for URLs and HDFS files.
                log.error("Failed to read contents from file {}", path, e);
                return PojoResult.error(attemptTime, "File not found: " + path, e);
            } catch (Exception e) {
                log.error("Failed to read contents from file {}", path, e);
                return PojoResult.error(attemptTime, "Failed to read contents from file " + path + ": " + e.getMessage(), e);
            }

            // Determine the format (XML, JSON, YAML) and use the corresponding mapper to deserialize the contents.
            T pojo;
            DataFormatMatcher format = formatDetector.findFormat(contents);
            if (format.hasMatch()) {
                JsonFactory factory = format.getMatch();
                try {
                    // Deserialize the POJO using the associated mapper for the format.
                    pojo = formatToMapper.get(factory.getFormatName()).readValue(contents, pojoClass);
                } catch (Exception e) {
                    log.error("Failed to deserialize file {} to a {}", path, pojoClass.getName(), e);
                    return PojoResult.error(attemptTime, "Failed to deserialize file to a " + pojoClass.getName(), e);
                }
            } else {
                // If we do not have a match for a supported mapper, return an error.
                log.debug("File {} could not be detected as XML, JSON, or YAML, skipping reload", path);
                return PojoResult.error(attemptTime, "File " + path + " must be XML, JSON, or YAML");
            }

            return PojoResult.success(attemptTime, pojo);
        } catch (Exception e) {
            log.error("Failed to reload new instance of {} from Zookeeper", pojoClass.getName(), e);
            throw new RuntimeException("Failed to load new instance of " + pojoClass.getName() + " from Zookeeper", e);
        }
    }

    /**
     * Return an {@link InputStream} for the file on the given path. The path will be examined and handled based on the following schemes:
     * <ul>
     * <li>{@code http://} or {@code https://}: The path will be treated as a URL.</li>
     * <li>{@code hdfs://}: The path will be treated as an HDFS filepath.</li>
     * <li>{@code file://} or none: The path will be treated as a local filepath.</li>
     * </ul>
     *
     * @param path
     *            the path
     * @return the new {@link InputStream}
     * @throws IOException
     *             if an {@link InputStream} cannot be created
     */
    private byte[] getFileContents(String path) throws IOException {
        URI uri = URI.create(path);
        String scheme = uri.getScheme();
        if (scheme != null) {
            if (scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https")) {
                return getContentFromURL(path);
            } else if (scheme.equalsIgnoreCase("hdfs")) {
                return getContentFromHdfs(uri);
            } else if (scheme.equalsIgnoreCase("file")) {
                return getContentFromLocalFs(uri.getPath());
            } else {
                throw new IOException("Unsupported URI scheme: " + scheme);
            }
        } else {
            return getContentFromLocalFs(uri.getPath());
        }
    }

    /**
     * Return the contents of the file on the given URL.
     *
     * @param path
     *            the URL
     * @return the {@link InputStream}
     * @throws IOException
     *             if an {@link InputStream} cannot be created
     */
    private byte[] getContentFromURL(String path) throws IOException {
        log.debug("Attempting to read file from URL: {}", path);
        URL url = new URL(path);
        try (InputStream is = url.openStream()) {
            return IOUtils.toByteArray(is);
        }
    }

    /**
     * Return the contents of the file on HDFS. The file system is resolved from the full URI, so any host and port in the URI are honored.
     *
     * @param uri
     *            the file URI
     * @return the {@link InputStream}
     * @throws IOException
     *             if no Hadoop configuration URLs were configured, or if an {@link InputStream} cannot be created
     */
    private byte[] getContentFromHdfs(URI uri) throws IOException {
        log.debug("Attempting to read file from HDFS: {}", uri);
        if (hadoopConfig == null) {
            throw new IOException("HDFS file paths require hdfsConfigUrls to be configured");
        }
        FileSystem fileSystem = FileSystem.get(uri, hadoopConfig);
        try (InputStream is = fileSystem.open(new org.apache.hadoop.fs.Path(uri))) {
            return IOUtils.toByteArray(is);
        }
    }

    /**
     * Return the contents of the file on the local filesystem.
     *
     * @param path
     *            the filepath
     * @return the {@link InputStream}
     * @throws IOException
     *             if an {@link InputStream} cannot be created
     */
    private byte[] getContentFromLocalFs(String path) throws IOException {
        log.debug("Attempting to read file from local filesystem: {}", path);
        try (InputStream is = Files.newInputStream(Path.of(path), StandardOpenOption.READ)) {
            return IOUtils.toByteArray(is);
        }
    }

    @Override
    public CloseableListener createListener(Consumer<T> consumer) {
        ZkPojoListener listener = new ZkPojoListener(consumer);
        this.listeners.add(listener);
        return listener;
    }

    @Override
    public void removeListener(CloseableListener listener) {
        this.listeners.removeIf((element) -> element == listener);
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

    public enum Trigger {
        /**
         * Indicates the triggering event was the creation of the node {@value ZkPojoPublisherImpl#NODE_PATH} with non-empty data.
         */
        PATH_NODE_CREATED,
        /**
         * Indicates the triggering event was the modification of the node {@value ZkPojoPublisherImpl#NODE_PATH} with non-empty data.
         */
        PATH_NODE_MODIFIED,
        /**
         * Indicates the triggering event was the creation of the node {@value ZkPojoPublisherImpl#NODE_TRIGGER}.
         */
        TRIGGER_NODE_CREATED,
        /**
         * Indicates the triggering event was the modification of the node {@value ZkPojoPublisherImpl#NODE_TRIGGER}.
         */
        TRIGGER_NODE_MODIFIED,
        /**
         * Indicates the triggering event was the deletion of the node {@value ZkPojoPublisherImpl#NODE_TRIGGER}.
         */
        TRIGGER_NODE_DELETED
    }

    public enum Status {
        /**
         * Indicates a pojo update was successfully loaded from Zookeeper and, if triggered by a trigger event, successfully published to all listeners.
         */
        SUCCESS,

        /**
         * Indicates an error occurred when trying to load a pojo update from Zookeeper.
         */
        LOAD_ERROR,

        /**
         * Indicates a pojo update was successfully loaded from Zookeeper, but one or more listeners threw an error when provided the updated pojo.
         */
        LISTENER_ERROR
    }

    /**
     * Represents an error, possible originating from an exception.
     */
    public static class Error {

        private final String message;
        private final String stacktrace;

        public static Error of(String message) {
            return new Error(message, null);
        }

        public static Error of(String message, Throwable throwable) {
            return new Error(message, ExceptionUtils.getStackTrace(throwable));
        }

        @JsonCreator
        public Error(@JsonProperty("message") String message, @JsonProperty("stacktrace") String stacktrace) {
            this.message = message;
            this.stacktrace = stacktrace;
        }

        public String getMessage() {
            return message;
        }

        public String getStacktrace() {
            return stacktrace;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            Error error = (Error) o;
            return Objects.equals(message, error.message) && Objects.equals(stacktrace, error.stacktrace);
        }

        @Override
        public int hashCode() {
            return Objects.hash(message, stacktrace);
        }

        @Override
        public String toString() {
            return new StringJoiner(", ", Error.class.getSimpleName() + "[", "]").add("message='" + message + "'").add("stacktrace='" + stacktrace + "'")
                            .toString();
        }
    }

    /**
     * Represents a result from {@link ZkPojoPublisherImpl#getPojoFromZk()}.
     */
    public static class PojoResult<T> {

        /**
         * The updated POJO. This will be null if no pojo update could be successfully loaded.
         */
        private final T pojo;

        /**
         * The status of loading the pojo.
         */
        private final Status status;

        /**
         * A list of any errors that occurred while trying to load the POJO.
         */
        private final List<Error> errors;

        /**
         * The time that loading the pojo was attempted.
         */
        private final Instant time;

        public static <T> PojoResult<T> success(Instant time, T pojo) {
            return new PojoResult<>(pojo, Status.SUCCESS, null, time);
        }

        public static <T> PojoResult<T> error(Instant time, String message) {
            return new PojoResult<>(null, Status.LOAD_ERROR, List.of(Error.of(message)), time);
        }

        public static <T> PojoResult<T> error(Instant time, String message, Exception exception) {
            return new PojoResult<>(null, Status.LOAD_ERROR, List.of(Error.of(message, exception)), time);
        }

        public static <T> PojoResult<T> listenerErrors(Instant time, T pojo, List<Error> errors) {
            return new PojoResult<>(pojo, Status.LISTENER_ERROR, errors, time);
        }

        public PojoResult(T pojo, Status status, List<Error> errors, Instant time) {
            this.pojo = pojo;
            this.status = status;
            this.errors = errors != null ? List.copyOf(errors) : List.of();
            this.time = time;
        }

        public T getPojo() {
            return pojo;
        }

        public Status getStatus() {
            return status;
        }

        public List<Error> getErrors() {
            return errors;
        }

        public Instant getTime() {
            return time;
        }

        @Override
        public String toString() {
            return new StringJoiner(", ", PojoResult.class.getSimpleName() + "[", "]").add("pojo=" + pojo).add("status=" + status).add("errors=" + errors)
                            .add("time=" + time).toString();
        }
    }

    /**
     * Represents a triggered publishing attempt.
     */
    public static class PublishAttempt {

        /**
         * The epoch time in milliseconds that a POJO publish was attempted.
         */
        private final long timestamp;

        /**
         * The action that triggered the POJO publish attempt.
         */
        private final Trigger trigger;

        /**
         * The final status of the POJO publish attempt.
         */
        private final Status status;

        /**
         * A list of any errors that occurred during the POJO publish attempt.
         */
        private final List<Error> errors;

        @JsonCreator
        public PublishAttempt(@JsonProperty("timestamp") long timestamp, @JsonProperty("cause") Trigger trigger, @JsonProperty("status") Status status,
                        @JsonProperty("errors") List<Error> errors) {
            this.timestamp = timestamp;
            this.trigger = trigger;
            this.status = status;
            this.errors = errors == null ? List.of() : List.copyOf(errors);
        }

        public long getTimestamp() {
            return timestamp;
        }

        public Trigger getCause() {
            return trigger;
        }

        public Status getStatus() {
            return status;
        }

        public List<Error> getErrors() {
            return errors;
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            PublishAttempt that = (PublishAttempt) o;
            return trigger == that.trigger && status == that.status && Objects.equals(timestamp, that.timestamp) && Objects.equals(errors, that.errors);
        }

        @Override
        public int hashCode() {
            return Objects.hash(trigger, status, timestamp, errors);
        }

        @Override
        public String toString() {
            return new StringJoiner(", ", PublishAttempt.class.getSimpleName() + "[", "]").add("time=" + timestamp).add("cause=" + trigger)
                            .add("status=" + status).add("errors=" + errors).toString();
        }
    }

    /**
     * A {@link CloseableListener} implementation that will pass along POJO updates to the internal consumer unless it is closed. Once closed, the listener will
     * be eligible for eviction by {@link #listenerCleanupExecutor}.
     */
    private class ZkPojoListener implements CloseableListener {

        private final AtomicBoolean closed = new AtomicBoolean(Boolean.FALSE);
        private final Consumer<T> consumer;

        ZkPojoListener(Consumer<T> consumer) {
            this.consumer = consumer;
        }

        void publish(T update) {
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
        }
    }
}
