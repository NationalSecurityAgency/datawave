package datawave.annotation.projection;

import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * Converts a selected scalar to the event text required by its configured format. Text, annotation Float scores, exact JSON numbers and Booleans each have an
 * explicit format. Numeric-looking strings remain strings, and exact JSON numbers are rendered without conversion through Float or Double.
 */
enum ScalarFormat {
    TEXT("text", ScopedSelector.Kind.STRING) {
        @Override
        String render(Object value, ProjectionWorkGuard work, String context) {
            if (!(value instanceof String)) {
                throw wrongKind(value, context);
            }
            work.checkTemporaryStringLength(((String) value).length());
            return (String) value;
        }
    },
    FLOAT("java-float-text", ScopedSelector.Kind.FLOAT) {
        @Override
        String render(Object value, ProjectionWorkGuard work, String context) {
            if (!(value instanceof Float) || !Float.isFinite((Float) value)) {
                throw wrongKind(value, context);
            }
            work.checkTemporaryStringLength(FLOAT_TEXT_BOUND);
            return Float.toString((Float) value);
        }
    },
    NUMBER("json-number-text", ScopedSelector.Kind.NUMBER) {
        @Override
        String render(Object value, ProjectionWorkGuard work, String context) {
            BigDecimal decimal = exactNumber(value);
            if (decimal == null) {
                throw wrongKind(value, context);
            }
            checkNumber(decimal);
            // The bound also covers the at-most-five zeros added when rendering a whole number below the scientific-notation cutoff.
            work.checkTemporaryStringLength((long) decimal.precision() + DECIMAL_TEXT_OVERHEAD);
            BigDecimal normalized = decimal.stripTrailingZeros();
            // After normalization, a negative scale counts the whole number's trailing zeros.
            if (normalized.scale() < 0 && normalized.scale() > -MIN_SCIENTIFIC_TRAILING_ZEROS) {
                return normalized.toPlainString();
            }
            return normalized.toString();
        }
    },
    BOOLEAN("boolean-text", ScopedSelector.Kind.BOOLEAN) {
        @Override
        String render(Object value, ProjectionWorkGuard work, String context) {
            if (!(value instanceof Boolean)) {
                throw wrongKind(value, context);
            }
            work.checkTemporaryStringLength(5);
            return value.toString();
        }
    };

    private static final int MAX_NUMERIC_DIGITS = 8 * 1024;
    private static final int MAX_EXPLICIT_EXPONENT = 10_000;
    // A decimal token's fractional digits and negative exponent can both increase its resulting scale.
    private static final int MAX_NUMERIC_SCALE = MAX_NUMERIC_DIGITS + MAX_EXPLICIT_EXPONENT;
    // ceil(8192 * log2(10)): check magnitude before conversion or decimal precision calculation can allocate digit text.
    private static final int MAX_SIGNIFICAND_BITS = 27_214;
    private static final int MIN_SCIENTIFIC_TRAILING_ZEROS = 6;
    // Include room for sign, decimal point and scientific exponent without expanding the exponent into zeros.
    private static final int FLOAT_TEXT_BOUND = 16;
    private static final int DECIMAL_TEXT_OVERHEAD = 16;

    private final String configuredName;
    private final ScopedSelector.Kind inputKind;

    ScalarFormat(String configuredName, ScopedSelector.Kind inputKind) {
        this.configuredName = configuredName;
        this.inputKind = inputKind;
    }

    static ScalarFormat named(String name) {
        for (ScalarFormat format : values()) {
            if (format.configuredName.equals(name)) {
                return format;
            }
        }
        throw new ProjectionException("Unknown scalar format: " + name);
    }

    /**
     * Checks a selected property's declared type during profile compilation. A prepared extension entry can have a data-dependent type, so its actual value is
     * checked by {@link #render(Object, ProjectionWorkGuard, String)} during projection.
     */
    void requireCompatible(ScopedSelector.Kind kind) {
        if (kind != ScopedSelector.Kind.DYNAMIC && kind != inputKind) {
            throw new ProjectionException("Configured format " + this + " is incompatible with declared " + kind);
        }
    }

    /**
     * Checks that the selected value has the type required by this format, then checks the proposed string size before rendering. Exact numbers remove
     * fractional trailing zeros. Whole numbers use scientific notation at six trailing zeros; small fractions retain BigDecimal's compact scientific notation.
     */
    abstract String render(Object value, ProjectionWorkGuard work, String context);

    final ProjectionException wrongKind(Object value, String context) {
        return new ProjectionException(
                        context + ": format " + configuredName + " cannot consume " + (value == null ? "null" : value.getClass().getSimpleName()));
    }

    /**
     * Converts supported exact numeric representations to BigDecimal. BigDecimal, BigInteger and integral wrapper types preserve their mathematical values. A
     * null result means the selected value has another type; strings and Float/Double are not converted to exact numbers.
     */
    static BigDecimal exactNumber(Object value) {
        if (value instanceof BigDecimal) {
            return (BigDecimal) value;
        }
        if (value instanceof BigInteger) {
            checkMagnitude((BigInteger) value);
            return new BigDecimal((BigInteger) value);
        }
        if (value instanceof Byte || value instanceof Short || value instanceof Integer || value instanceof Long) {
            return BigDecimal.valueOf(((Number) value).longValue());
        }
        return null;
    }

    /**
     * Checks the size of an already prepared exact number before formatting it. Significand and scale bounds conservatively follow the 8-KiB numeric-token
     * limit and the +/-10,000 explicit-exponent limit. Preparation must check the original token bytes and exponent before constructing the number; these
     * checks protect rendering of the resulting Java value.
     */
    static void checkNumber(BigDecimal value) {
        checkMagnitude(value.unscaledValue());
        if (value.precision() > MAX_NUMERIC_DIGITS || value.scale() < -MAX_EXPLICIT_EXPONENT || value.scale() > MAX_NUMERIC_SCALE) {
            throw new ProjectionException("Exact number exceeds the bounded numeric representation");
        }
    }

    private static void checkMagnitude(BigInteger value) {
        if (value.bitLength() > MAX_SIGNIFICAND_BITS) {
            throw new ProjectionException("Exact number exceeds the bounded numeric representation");
        }
    }
}
