package datawave.ingest.mapreduce.handler;

import java.util.Objects;
import java.util.function.Function;

/**
 * Remembers the result of a function for the most recent key only. Keys are compared by reference, so a repeated key costs a single comparison and never
 * invokes {@code hashCode} or {@code equals}. An equal but distinct key is simply recomputed.
 * <p>
 * Intended for tight loops that repeatedly derive a value from the same instance, such as flattening the event visibility for every field. The function must
 * depend only on the key, and the key must not be modified while it is remembered. The same value instance is returned for a repeated key, so callers must not
 * modify it.
 * <p>
 * This class is not thread-safe.
 *
 * @param <K>
 *            the key type
 * @param <V>
 *            the value type
 */
public final class IdentityMemo<K,V> {

    private final Function<? super K,? extends V> function;

    private K lastKey;
    private V lastValue;

    /**
     * @param function
     *            computes the value for a key that is not the most recent one
     */
    public IdentityMemo(Function<? super K,? extends V> function) {
        this.function = Objects.requireNonNull(function);
    }

    /**
     * Get the value for the key, computing it unless this is the same instance as the previous key. A null key is always passed through to the function.
     *
     * @param key
     *            the key
     * @return the value for the key
     */
    public V get(K key) {
        if (key == null) {
            return function.apply(null);
        }
        if (key != lastKey) {
            // compute first, so that an exception leaves the previous entry intact
            V value = function.apply(key);
            lastKey = key;
            lastValue = value;
        }
        return lastValue;
    }
}
