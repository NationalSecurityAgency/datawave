package datawave.webservice.query.limit;

import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.function.Consumer;

/**
 * A resource created before obtaining a lock, so that other threads are not blocked while it is created, or the error that occurred while creating it. The
 * resource is handed over via {@link #take()}. If it is never taken, e.g. because activation failed before needing it, {@link #close()} releases it.
 * <p>
 * Instances are only accessed by the thread that prepared them.
 *
 * @param <R>
 *            the resource type
 */
final class PreparedResource<R> implements AutoCloseable {

    /**
     * The input the resource was created from, possibly null.
     */
    private final Object source;
    private final R resource;
    private final Exception error;
    private final Consumer<R> releaser;
    private boolean taken;

    /**
     * Create the resource, capturing any error that occurs rather than throwing it, so that the error is reported by {@link #take()} at the point where the
     * resource is needed.
     *
     * @param source
     *            the input the resource is created from, compared by {@link #isFor(Object)}. May be null.
     * @param creator
     *            creates the resource
     * @param releaser
     *            releases the resource if it is not taken
     * @return the prepared resource
     */
    static <R> PreparedResource<R> of(Object source, Callable<R> creator, Consumer<R> releaser) {
        try {
            return new PreparedResource<>(source, creator.call(), null, releaser);
        } catch (Exception e) {
            return new PreparedResource<>(source, null, e, releaser);
        }
    }

    private PreparedResource(Object source, R resource, Exception error, Consumer<R> releaser) {
        this.source = source;
        this.resource = resource;
        this.error = error;
        this.releaser = releaser;
    }

    /**
     * Return whether the resource was created from the given input.
     *
     * @param source
     *            the input
     * @return true if the resource was created from an equal input, or false otherwise
     */
    boolean isFor(Object source) {
        return Objects.equals(this.source, source);
    }

    /**
     * Return the resource without taking it, so that other resources can be prepared from it. {@link #close()} will still release it if it is not taken.
     *
     * @return the resource, or null if an error occurred while creating it
     */
    R peek() {
        return resource;
    }

    /**
     * Take the resource. Once taken, {@link #close()} will not release it.
     *
     * @return the resource
     * @throws Exception
     *             the error that occurred while creating the resource, if any
     */
    R take() throws Exception {
        if (error != null) {
            throw error;
        }
        taken = true;
        return resource;
    }

    /**
     * Release the resource if it was created but not taken.
     */
    @Override
    public void close() {
        if (resource != null && !taken) {
            releaser.accept(resource);
        }
    }
}
