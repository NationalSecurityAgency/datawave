package datawave.core.common.zookeeper;

import java.util.function.Consumer;

/**
 * A publisher that will, when triggered, load a new instance of a configured
 */
public interface ZkPojoPublisher<T> {

    /**
     * Create and return a new listener that will listen for new publishes of a {@link T} instance from this {@link ZkPojoPublisher}. The new listener will be
     * registered with this {@link ZkPojoPublisher}. Closing the listener via {@link CloseableListener#close()} will prevent the listener from receiving any
     * more updates, and will result in its eviction from this {@link ZkPojoPublisher}.
     *
     * @param consumer
     *            the consumer that will be supplied the instance of {@code T}
     * @return the new listener
     */
    CloseableListener createListener(Consumer<T> consumer);

    /**
     * Remove a listener.
     *
     * @param listener
     *            the listener to remove
     */
    void removeListener(CloseableListener listener);
}
