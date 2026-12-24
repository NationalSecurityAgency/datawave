package datawave.webservice.query.limit;

import static datawave.webservice.query.limit.QueryLimiterUtils.QUERIES_ROOT_PATH;
import static datawave.webservice.query.limit.QueryLimiterUtils.QUERY_LOGICS_ROOT_PATH;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeQueryLogic;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeSystem;
import static datawave.webservice.query.limit.QueryLimiterUtils.normalizeUserDn;

import java.io.ByteArrayOutputStream;
import java.io.DataOutput;
import java.io.DataOutputStream;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.nodes.PersistentNode;
import org.apache.hadoop.io.WritableUtils;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;

/**
 * This class provides methods for leveraging Zookeeper to track queries and their active status.
 */
class ActiveQueryTracker {

    private static final Logger log = LoggerFactory.getLogger(ActiveQueryTracker.class);

    /**
     * The Zookeeper client.
     */
    private final CuratorFramework client;

    /**
     * The timeout for a node to be created.
     */
    private final int nodeCreationTimeout;

    /**
     * The time unit for {@link #nodeCreationTimeout}.
     */
    private final TimeUnit nodeCreationTimeoutUnit;

    /**
     * Returns whether a query logic is already known to be tracked in Zookeeper, used to skip creating query logic nodes that already exist. It is consulted on
     * every call to {@link #trackQuery(String, String, String, String)}, so that it can reflect the owner's current local mirror of tracked query logics.
     */
    private final Predicate<String> isQueryLogicTracked;

    /**
     * Create and return a new {@link ActiveQueryTracker} instance that always attempts to create the query logic node when tracking a query.
     */
    public ActiveQueryTracker(CuratorFramework client, int nodeCreationTimeout, TimeUnit nodeCreationTimeoutUnit) {
        this(client, (queryLogic) -> false, nodeCreationTimeout, nodeCreationTimeoutUnit);
    }

    /**
     * Create and return a new {@link ActiveQueryTracker} instance that skips creating the query logic node when tracking a query if the given predicate reports
     * that the query logic is already tracked.
     *
     * @param client
     *            the Zookeeper client
     * @param isQueryLogicTracked
     *            returns whether the given query logic is already tracked in Zookeeper, consulted each time a query is tracked
     * @param nodeCreationTimeout
     *            the timeout for creating the ephemeral node for a query
     * @param nodeCreationTimeoutUnit
     *            the time unit for the node creation timeout
     */
    public ActiveQueryTracker(CuratorFramework client, Predicate<String> isQueryLogicTracked, int nodeCreationTimeout, TimeUnit nodeCreationTimeoutUnit) {
        Preconditions.checkNotNull(client, "zookeeper client cannot be null");
        Preconditions.checkNotNull(isQueryLogicTracked, "isQueryLogicTracked cannot be null");
        Preconditions.checkArgument(nodeCreationTimeout > 0, "nodeCreationTimeout must be greater than 0");
        Preconditions.checkNotNull(nodeCreationTimeoutUnit, "nodeCreationTimeoutUnit must not be null");
        this.client = client;
        this.isQueryLogicTracked = isQueryLogicTracked;
        this.nodeCreationTimeout = nodeCreationTimeout;
        this.nodeCreationTimeoutUnit = nodeCreationTimeoutUnit;
    }

    /**
     * Begin tracking an active query.
     * <ul>
     * <li>The node {@code /queryLogics/<queryLogic>} will be created with empty data if it does not already exist.</li>
     * <li>An ephemeral node {@code /queries/<queryId>} will be created with data consisting of a byte array with the user DN, system, and query logic written
     * to it. The node will be closeable by the returned {@link QueryHeartbeat}.</li>
     * </ul>
     *
     * @param queryId
     *            the query's ID, a UUID
     * @param userDn
     *            the DN of the user who submitted the query
     * @param system
     *            the system the query was submitted on
     * @param queryLogic
     *            the query logic of the query
     * @return a new query heartbeat that can close the ephemeral nodes associated with the query
     * @throws QueryAlreadyTrackedException
     *             if the given query ID is already being tracked as an active query
     * @throws IllegalArgumentException
     *             if the user DN or query logic is null or blank
     */
    public QueryHeartbeat trackQuery(String queryId, String userDn, String system, String queryLogic) throws QueryLimitException {
        // Normalize the userDN, system, and queryLogic.
        userDn = normalizeUserDn(userDn);
        system = normalizeSystem(system);
        queryLogic = normalizeQueryLogic(queryLogic);

        if (log.isTraceEnabled()) {
            log.trace("Tracking query: queryId={}, user='{}', system='{}', queryLogic='{}'", queryId, userDn, system, queryLogic);
        }

        try {
            // Verify that the query is not already being tracked.
            verifyQueryIsNotTracked(queryId);

            // Track the query logic as a distinct query logic if not already tracked.
            trackDistinctQueryLogic(queryLogic);

            // Create and return the query heartbeat.
            return createHeartbeat(queryId, userDn, system, queryLogic);
        } catch (QueryLimitException e) {
            throw e;
        } catch (Exception e) {
            throw new QueryLimitException("Failed to track query '" + queryId + "'", e);
        }
    }

    /**
     * Verify a node is not already present with the given query ID.
     *
     * @param queryId
     *            the query ID
     * @throws Exception
     *             if an error occurs with Zookeeper
     * @throws QueryAlreadyTrackedException
     *             if the query is already tracked
     */
    private void verifyQueryIsNotTracked(String queryId) throws Exception {
        // Verify we are not already tracking the query.
        String queryIdPath = getQueryIdPath(queryId);
        Stat stat = client.checkExists().forPath(queryIdPath);
        if (stat != null) {
            throw new QueryAlreadyTrackedException(queryId);
        }
    }

    /**
     * Create the node {@code /queryLogics/<queryLogic>} if it does not already exist.
     *
     * @param queryLogic
     *            the query logic
     * @throws Exception
     *             if an error occurs with Zookeeper
     */
    private void trackDistinctQueryLogic(String queryLogic) throws Exception {
        // Skip the round trip to Zookeeper if the query logic is already known to be tracked.
        if (isQueryLogicTracked.test(queryLogic)) {
            return;
        }
        try {
            client.create().creatingParentsIfNeeded().forPath(getQueryLogicPath(queryLogic));
        } catch (KeeperException.NodeExistsException e) {
            // Do nothing, the queryLogic was tracked on another thread.
        }
    }

    /**
     * Create and return a new {@link QueryHeartbeat} that contains an ephemeral node closeable by the heartbeat. The node will have the path
     * {@code /queries/<queryId>}, and its data will consist of the userDn, system, and queryLogic written to it. The node will not persist beyond the lifetime
     * of the client for this {@link ActiveQueryTracker}.
     *
     * @param queryId
     *            the query ID
     * @param userDn
     *            the user DN
     * @param system
     *            the system
     * @param queryLogic
     *            the query logic
     * @return the new heartbeat
     * @throws InterruptedException
     *             if the thread is interrupted while waiting for the ephemeral node to be created
     */
    private QueryHeartbeat createHeartbeat(String queryId, String userDn, String system, String queryLogic) throws InterruptedException {
        byte[] data = createData(userDn, system, queryLogic);
        PersistentNode node = new PersistentNode(client, CreateMode.EPHEMERAL, false, getQueryIdPath(queryId), data, true);

        // Start the node.
        startNode(node);

        return new QueryHeartbeat(queryId, node);
    }

    /**
     * Start the given nodes.
     *
     * @param node
     *            the node to start
     * @throws NodeCreationTimeoutException
     *             if the nodes are not created within the configured timeout
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    private void startNode(PersistentNode node) throws InterruptedException, NodeCreationTimeoutException {
        boolean timedOut = false;
        // Attempt to start the node.
        try {
            node.start();
            boolean started = node.waitForInitialCreate(nodeCreationTimeout, nodeCreationTimeoutUnit);
            if (!started) {
                timedOut = true;
            }
        } catch (InterruptedException e) {
            // If the thread is interrupted, close the node and rethrow the exception.
            try {
                node.close();
            } catch (Exception e1) {
                e.addSuppressed(new QueryLimitException("Error closing PersistentNode", e1));
            }
            Thread.currentThread().interrupt();
            throw e;
        }

        // If the node was not created within the timeout, close it and throw an exception.
        if (timedOut) {
            try {
                node.close();
            } catch (Exception e) {
                log.error("Error closing PersistentNode", e);
            }
            throw new NodeCreationTimeoutException(
                            "Failed to create node in Zookeeper within timeout of " + nodeCreationTimeout + " " + nodeCreationTimeoutUnit);
        }
    }

    /**
     * Return the path {@code /queryLogics/<queryLogic>}
     *
     * @param queryLogic
     *            the query logic
     * @return the path
     */
    private static String getQueryLogicPath(String queryLogic) {
        return QUERY_LOGICS_ROOT_PATH + "/" + queryLogic;
    }

    /**
     * Return the path {@code /queries/<queryId>}
     *
     * @param queryId
     *            the query ID
     * @return the path
     */
    static String getQueryIdPath(String queryId) {
        return QUERIES_ROOT_PATH + "/" + queryId;
    }

    /**
     * Create a byte array that has the given user DN, system, and query logic written to it.
     *
     * @param userDn
     *            the user DN
     * @param system
     *            the system
     * @param queryLogic
     *            the query logic
     * @return the byte array
     */
    private static byte[] createData(String userDn, String system, String queryLogic) {
        try {
            ByteArrayOutputStream stream = new ByteArrayOutputStream();
            DataOutput dataOutput = new DataOutputStream(stream);
            WritableUtils.writeString(dataOutput, userDn);
            WritableUtils.writeString(dataOutput, system);
            WritableUtils.writeString(dataOutput, queryLogic);
            return stream.toByteArray();
        } catch (Exception e) {
            throw new QueryLimitException("Failed to create data byte array", e);
        }
    }
}
