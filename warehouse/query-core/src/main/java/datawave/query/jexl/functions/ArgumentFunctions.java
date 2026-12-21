package datawave.query.jexl.functions;

import java.time.Clock;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;

/**
 * Inline functions that may be supplied as arguments to other query functions, e.g. {@code filter:timeFunction(EVENT_DATE, arg:today(), '-', '>', 1)}. These
 * are resolved to literal values during query planning and are never evaluated on the tservers, so this namespace is not registered with the JEXL engine.
 */
public final class ArgumentFunctions {

    public static final String ARG_FUNCTION_NAMESPACE = "arg";

    /**
     * The last millisecond of the current day, GMT.
     */
    public static final String TODAY = "today";

    /**
     * The current time, GMT.
     */
    public static final String NOW = "now";

    /**
     * Do not allow the class to be instantiated.
     */
    private ArgumentFunctions() {
        throw new UnsupportedOperationException();
    }

    /**
     * Return the last millisecond of the current day in GMT, i.e. 23:59:59.999Z, as milliseconds since the epoch.
     *
     * @param clock
     *            the clock supplying the current instant
     * @return the end of the current day in ms since epoch
     */
    public static long today(Clock clock) {
        return LocalDate.now(clock.withZone(ZoneOffset.UTC)).atTime(LocalTime.MAX).truncatedTo(ChronoUnit.MILLIS).toInstant(ZoneOffset.UTC).toEpochMilli();
    }

    /**
     * Return the current time as milliseconds since the epoch.
     *
     * @param clock
     *            the clock supplying the current instant
     * @return the current time in ms since epoch
     */
    public static long now(Clock clock) {
        return clock.millis();
    }
}
