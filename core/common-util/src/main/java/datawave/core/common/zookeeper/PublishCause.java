package datawave.core.common.zookeeper;

/**
 * The event that triggered a {@link ZkPojoPublisherImpl} publish attempt.
 */
public enum PublishCause {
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
