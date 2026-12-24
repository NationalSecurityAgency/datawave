package datawave.core.common.zookeeper;

import java.io.Serializable;
import java.util.List;
import java.util.Objects;
import java.util.StringJoiner;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents a triggered {@link ZkPojoPublisherImpl} publishing attempt. This is recorded as JSON in the latest attempt node.
 */
public class PublishAttempt implements Serializable {

    private static final long serialVersionUID = 1L;

    /**
     * The epoch time in milliseconds that a POJO publish was attempted.
     */
    private final long timestamp;

    /**
     * The action that triggered the POJO publish attempt.
     */
    private final PublishCause cause;

    /**
     * The final status of the POJO publish attempt.
     */
    private final PublishStatus status;

    /**
     * A list of any errors that occurred during the POJO publish attempt.
     */
    private final List<PublishError> errors;

    @JsonCreator
    public PublishAttempt(@JsonProperty("timestamp") long timestamp, @JsonProperty("cause") PublishCause cause, @JsonProperty("status") PublishStatus status,
                    @JsonProperty("errors") List<PublishError> errors) {
        this.timestamp = timestamp;
        this.cause = cause;
        this.status = status;
        this.errors = errors == null ? List.of() : List.copyOf(errors);
    }

    public long getTimestamp() {
        return timestamp;
    }

    public PublishCause getCause() {
        return cause;
    }

    public PublishStatus getStatus() {
        return status;
    }

    public List<PublishError> getErrors() {
        return errors;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        PublishAttempt that = (PublishAttempt) o;
        return cause == that.cause && status == that.status && Objects.equals(timestamp, that.timestamp) && Objects.equals(errors, that.errors);
    }

    @Override
    public int hashCode() {
        return Objects.hash(cause, status, timestamp, errors);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", PublishAttempt.class.getSimpleName() + "[", "]").add("time=" + timestamp).add("cause=" + cause).add("status=" + status)
                        .add("errors=" + errors).toString();
    }
}
