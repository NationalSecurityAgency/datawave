package datawave.core.common.zookeeper;

import java.io.Serializable;
import java.util.Objects;
import java.util.StringJoiner;

import org.apache.commons.lang3.exception.ExceptionUtils;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Represents an error recorded in a {@link PublishAttempt}, possibly originating from an exception.
 */
public class PublishError implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String message;
    private final String stacktrace;

    public static PublishError of(String message) {
        return new PublishError(message, null);
    }

    public static PublishError of(String message, Throwable throwable) {
        return new PublishError(message, ExceptionUtils.getStackTrace(throwable));
    }

    @JsonCreator
    public PublishError(@JsonProperty("message") String message, @JsonProperty("stacktrace") String stacktrace) {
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
        PublishError error = (PublishError) o;
        return Objects.equals(message, error.message) && Objects.equals(stacktrace, error.stacktrace);
    }

    @Override
    public int hashCode() {
        return Objects.hash(message, stacktrace);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", PublishError.class.getSimpleName() + "[", "]").add("message='" + message + "'").add("stacktrace='" + stacktrace + "'")
                        .toString();
    }
}
