package datawave.core.common.zookeeper;

/**
 * A closeable listener.
 */
public interface CloseableListener {

    /**
     * Close the listener and ignore future events.
     */
    void close();

    /**
     * Return whether the listener is closed.
     *
     * @return true if the listener is closed, or false otherwise.
     */
    boolean isClosed();
}
