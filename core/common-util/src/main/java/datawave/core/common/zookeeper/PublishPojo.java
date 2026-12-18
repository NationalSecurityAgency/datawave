package datawave.core.common.zookeeper;

import java.util.List;
import java.util.StringJoiner;

/**
 * Represents the result of a {@link ZkPojoPublisherImpl} attempt to load a POJO.
 */
public class PublishPojo<T> {

    /**
     * The updated POJO. This will be null if no pojo update could be successfully loaded.
     */
    private final T pojo;

    /**
     * The status of loading the pojo.
     */
    private final PublishStatus status;

    /**
     * A list of any errors that occurred while trying to load the POJO.
     */
    private final List<PublishError> errors;

    public static <T> PublishPojo<T> success(T pojo) {
        return new PublishPojo<>(pojo, PublishStatus.SUCCESS, null);
    }

    public static <T> PublishPojo<T> error(String message) {
        return new PublishPojo<>(null, PublishStatus.LOAD_ERROR, List.of(PublishError.of(message)));
    }

    public static <T> PublishPojo<T> error(String message, Exception exception) {
        return new PublishPojo<>(null, PublishStatus.LOAD_ERROR, List.of(PublishError.of(message, exception)));
    }

    public static <T> PublishPojo<T> listenerErrors(T pojo, List<PublishError> errors) {
        return new PublishPojo<>(pojo, PublishStatus.LISTENER_ERROR, errors);
    }

    public PublishPojo(T pojo, PublishStatus status, List<PublishError> errors) {
        this.pojo = pojo;
        this.status = status;
        this.errors = errors != null ? List.copyOf(errors) : List.of();
    }

    public T getPojo() {
        return pojo;
    }

    public PublishStatus getStatus() {
        return status;
    }

    public List<PublishError> getErrors() {
        return errors;
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", PublishPojo.class.getSimpleName() + "[", "]").add("pojo=" + pojo).add("status=" + status).add("errors=" + errors)
                        .toString();
    }
}
