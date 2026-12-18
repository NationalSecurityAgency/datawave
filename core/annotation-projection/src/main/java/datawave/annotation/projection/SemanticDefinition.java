package datawave.annotation.projection;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Checks the keys and Java value types of an already parsed semantic configuration object. These helpers reject unknown or missing keys and values with the
 * wrong type; they do not convert strings to numbers or Booleans. The caller's setup loader owns JSON parsing and validation of the enclosing profile document.
 */
final class SemanticDefinition {
    private SemanticDefinition() {}

    static Map<?,?> asMap(Object value) {
        checkInstanceOf(value, Map.class, "Expected a semantic object");
        return (Map<?,?>) value;
    }

    static void checkKeysExact(Map<?,?> object, String... expected) {
        Set<String> keys = Set.of(expected);
        if (!object.keySet().equals(keys)) {
            throw new ProjectionException("Expected exactly keys " + keys + "; received " + object.keySet());
        }
    }

    static String asString(Object value) {
        checkInstanceOf(value, String.class, "Expected a configured string");
        return (String) value;
    }

    static String asNonBlankString(Object value) {
        checkNonBlankString(value);
        return (String) value;
    }

    static void checkNonBlankString(Object value) {
        if (isBlank(asString(value))) {
            throw new ProjectionException("Configured identity must be nonblank");
        }
    }

    static boolean asBoolean(Object value) {
        checkInstanceOf(value, Boolean.class, "Expected a configured Boolean");
        return (Boolean) value;
    }

    static List<?> asNonEmptyList(Object value) {
        checkInstanceOf(value, List.class, "Expected a nonempty configured array");
        if (((List<?>) value).isEmpty()) {
            throw new ProjectionException("Expected a nonempty configured array");
        }
        return (List<?>) value;
    }

    static void checkInstanceOf(Object value, Class<?> type) {
        checkInstanceOf(value, type, "Expected a configured " + type.getSimpleName());
    }

    static void checkInstanceOf(Object value, Class<?> type, String message) {
        if (!type.isInstance(value)) {
            throw new ProjectionException(message);
        }
    }

    /**
     * Returns whether every Java character is whitespace according to {@link Character#isWhitespace(char)}. This test runs before final {@link String#trim()}:
     * em-space is blank, while non-breaking space and some control characters are not. Empty strings are also blank.
     */
    static boolean isBlank(String value) {
        for (int i = 0; i < value.length(); i++) {
            if (!Character.isWhitespace(value.charAt(i))) {
                return false;
            }
        }
        return true;
    }
}
