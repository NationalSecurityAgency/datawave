package datawave.core.common.zookeeper;

/**
 * The final status of a {@link ZkPojoPublisherImpl} publish attempt.
 */
public enum PublishStatus {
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
