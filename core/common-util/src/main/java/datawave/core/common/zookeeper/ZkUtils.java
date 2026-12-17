package datawave.core.common.zookeeper;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.server.quorum.QuorumPeer;
import org.apache.zookeeper.server.quorum.QuorumPeerConfig;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.google.common.base.Preconditions;

/**
 * Utility class for Zookeeper operations.
 */
public final class ZkUtils {

    // @formatter:off
    private static final Cache<String,String> zkConfigCache = Caffeine.newBuilder()
                    .maximumSize(16)
                    .expireAfterWrite(Duration.ofMinutes(10))
                    .build();
    // @formatter:on

    private static final Pattern CONSECUTIVE_SLASH_REGEX = Pattern.compile("/{2,}");

    /**
     * Return a formatted Zookeeper connect string that can be used to connect to a running Zookeeper server. If the string is a path to a Zookeeper
     * configuration file, the connect string will be resolved using {@link QuorumPeerConfig}. If a connect string is already cached for the given config
     * argument, the cached connect string will be returned.
     *
     * @param config
     *            the configuration file/string
     * @return the configuration
     * @throws NullPointerException
     *             if the configuration string is null
     * @throws IllegalArgumentException
     *             if config is null or blank, or is a path to a Zookeeper configuration file that could not be parsed with {@link QuorumPeerConfig}
     */
    public static String getConnectString(String config) {
        Preconditions.checkArgument(config != null && !config.isBlank(), "config must not be null or blank");
        String connectString = zkConfigCache.getIfPresent(config);
        if (connectString == null) {
            Path path;
            try {
                path = getPath(config);
            } catch (Exception e) {
                // Try the config as is.
                return config;
            }
            try {
                connectString = parseQuorumPeerConfig(path);
                zkConfigCache.put(config, connectString);
            } catch (QuorumPeerConfig.ConfigException e) {
                throw new IllegalArgumentException("Unable to parse quorum peer config from file: " + config, e);
            }
        }
        return connectString;
    }

    /**
     * Return a {@link Path} for the given filepath if it points to a valid file.
     *
     * @param filepath
     *            the filepath
     * @return the {@link Path}
     * @throws Exception
     *             if the filepath cannot be parsed as a URI or does not point to a regular file
     */
    private static Path getPath(String filepath) throws Exception {
        URI uri = new URI(filepath);
        // Create the path differently depending on whether the config is a filepath with a URI scheme or not. This is important to avoid errors when trying
        // to determine if the config points to a file.
        Path path = uri.getScheme() != null ? Paths.get(uri) : Paths.get(filepath);
        if (!Files.isRegularFile(path)) {
            throw new IllegalArgumentException(filepath + " does not point to a file");
        }
        return path;
    }

    /**
     * Return a formatted Zookeeper connect string that can be used to connect to a running Zookeeper server.
     *
     * @param path
     *            the path to the configuration file
     * @return the configuration
     * @throws QuorumPeerConfig.ConfigException
     *             if the argument is a file that cannot be parsed as a zookeeper config file
     */
    private static String parseQuorumPeerConfig(Path path) throws QuorumPeerConfig.ConfigException {
        // If the config points to an existing file, attempt to parse it as a zookeeper config file.
        QuorumPeerConfig config = new QuorumPeerConfig();
        config.parse(path.toString());
        StringBuilder sb = new StringBuilder();

        int port = config.getClientPortAddress().getPort();

        // If there are any servers in the config, add their client addresses.
        for (QuorumPeer.QuorumServer server : config.getServers().values()) {
            if (sb.length() > 0) {
                sb.append(',');
            }
            sb.append(server.addr.getReachableOrOne().getHostName()).append(':').append(port);
        }

        // If no server addresses were added, use the hostname of the client port address.
        if (sb.length() == 0) {
            sb.append(config.getClientPortAddress().getHostName()).append(':').append(port);
        }
        return sb.toString();
    }

    /**
     * Returns whether the given client is connected to Zookeeper.
     *
     * @param client
     *            the client
     * @return true if the client is connected to Zookeeper or false otherwise
     */
    public static boolean isConnected(CuratorFramework client) {
        return client != null && client.getZookeeperClient().isConnected();
    }

    /**
     * Checks that the given client is non-null and is connected to Zookeeper.
     *
     * @param client
     *            the Zookeeper client
     * @throws NullPointerException
     *             if the client is null
     * @throws IllegalStateException
     *             if the client is not connected to Zookeeper
     */
    public static void checkConnected(CuratorFramework client) {
        Preconditions.checkNotNull(client, "client must not be null");
        Preconditions.checkState(isConnected(client), "client must be connected to Zookeeper");
    }

    /**
     * Starts the given client and waits for it to be connected, throwing an exception if the client does not connect within the timeout
     *
     * @param client
     *            the client to start
     * @param maxWaitTime
     *            the max wait time
     * @param timeUnit
     *            the max wait time unit
     * @throws InterruptedException
     *             if the thread is interrupted
     * @throws TimeoutException
     *             if the client fails to connect within the timeout
     * @throws NullPointerException
     *             if the client or timeUnit is null
     * @throws IllegalArgumentException
     *             if maxWaitTime is not greater than 0
     */
    public static void start(CuratorFramework client, int maxWaitTime, TimeUnit timeUnit) throws InterruptedException, TimeoutException {
        Preconditions.checkNotNull(client, "client must not be null");
        Preconditions.checkArgument(maxWaitTime > 0, "maxWaitTime must be greater than 0");
        Preconditions.checkNotNull(timeUnit, "timeUnit must not be null");
        client.start();
        boolean connected = client.blockUntilConnected(maxWaitTime, timeUnit);
        if (!connected) {
            throw new TimeoutException("Failed to connect to Zookeeper within timeout of " + maxWaitTime + " " + timeUnit);
        }
    }

    /**
     * Do not allow this class to be instantiated.
     */
    private ZkUtils() {
        throw new UnsupportedOperationException();
    }
}
