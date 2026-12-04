package datawave.query.attributes;

import java.lang.reflect.Constructor;

/**
 * Cache constructor lookups by class identity without changing constructor access or lookup failures.
 */
final class SerializationConstructors {
    private static final ClassValue<Constructor<?>> CONSTRUCTORS = new ClassValue<Constructor<?>>() {
        @Override
        protected Constructor<?> computeValue(Class<?> type) {
            try {
                return type.getDeclaredConstructor();
            } catch (NoSuchMethodException e) {
                throw new MissingConstructorException(e);
            }
        }
    };

    private SerializationConstructors() {
        // static utility
    }

    static Constructor<?> constructor(Class<?> type) throws NoSuchMethodException {
        try {
            return CONSTRUCTORS.get(type);
        } catch (MissingConstructorException e) {
            // Keep the checked exception expected by the readers' existing fallback handling.
            throw (NoSuchMethodException) e.getCause();
        }
    }

    private static final class MissingConstructorException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private MissingConstructorException(NoSuchMethodException cause) {
            super(cause);
        }
    }
}
