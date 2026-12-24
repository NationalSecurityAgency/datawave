package datawave.webservice.query.limit;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;
import java.util.function.Consumer;

import org.apache.curator.framework.recipes.nodes.PersistentNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Represents a heartbeat for an active query. As long as the connection to Zookeeper is not disrupted, the heartbeat will persist and indicate that a query is
 * currently running.
 */
public class QueryHeartbeat {

    private static final Logger log = LoggerFactory.getLogger(QueryHeartbeat.class);

    private final String queryId;
    private final PersistentNode node;

    private final List<Consumer<String>> listeners = new ArrayList<>();
    // Volatile since heartbeats may be stopped by a different thread than the one checking whether they are stopped.
    private volatile boolean stopped = false;

    public QueryHeartbeat(String queryId, PersistentNode node) {
        Objects.requireNonNull(queryId, "queryId must not be null");
        Objects.requireNonNull(node, "node must not be null");
        this.queryId = queryId;
        this.node = node;
    }

    /**
     * Return the ID of the query this heartbeat is associated with.
     *
     * @return the query ID
     */
    public String getQueryId() {
        return queryId;
    }

    /**
     * Return the underlying node.
     *
     * @return the nodes
     */
    public PersistentNode getNode() {
        return node;
    }

    /**
     * Stop and delete the heartbeat.
     *
     * @throws IOException
     *             if an error occurs while deleting the heartbeat.
     */
    public void stop() throws IOException {
        stopWithoutNotifyingListener();
        listeners.forEach((listener) -> listener.accept(queryId));
    }

    /**
     * Stop and delete the heartbeat without notifying the internal listener. This is used by {@link QueryHeartbeatCache} to avoid necessary looping calls.
     */
    public void stopWithoutNotifyingListener() {
        if (!stopped) {
            try {
                this.node.close();
            } catch (Exception e) {
                log.error("Error closing ephemeral node", e);
            } finally {
                stopped = true;
            }
        }
    }

    /**
     * Return whether this {@link QueryHeartbeat} is considered stopped.
     *
     * @return true if the heartbeat is stopped, or false otherwise
     */
    public boolean isStopped() {
        return this.node.getActualPath() == null;
    }

    /**
     * Add a listener for this {@link QueryHeartbeat} to notify when {@link QueryHeartbeat#stop()} has been called. The listener will be provided the query ID.
     *
     * @param listener
     *            the listener
     */
    public void addListener(Consumer<String> listener) {
        this.listeners.add(listener);
    }

    /**
     * Remove the given listener by identity from this {@link QueryHeartbeat}.
     *
     * @param listener
     *            the listener to remove
     */
    public void removeListener(Consumer<String> listener) {
        this.listeners.removeIf(element -> element == listener);
    }

    /**
     * Clear the listeners for this {@link QueryHeartbeat}.
     */
    public void clearListeners() {
        listeners.clear();
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass())
            return false;
        QueryHeartbeat heartbeat = (QueryHeartbeat) o;
        return Objects.equals(queryId, heartbeat.queryId) && Objects.equals(node, heartbeat.node) && Objects.equals(listeners, heartbeat.listeners);
    }

    @Override
    public int hashCode() {
        return Objects.hash(queryId, node, listeners);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", QueryHeartbeat.class.getSimpleName() + "[", "]").add("queryId=" + queryId).add("node=" + node)
                        .add("listener=" + listeners).toString();
    }
}
