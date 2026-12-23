package datawave.query.jexl.visitors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import org.apache.commons.jexl3.parser.ASTJexlScript;
import org.apache.commons.jexl3.parser.ParseException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import datawave.query.exceptions.DatawaveFatalQueryException;
import datawave.query.jexl.JexlASTHelper;
import datawave.test.JexlNodeAssert;
import datawave.webservice.query.exception.BadRequestQueryException;
import datawave.webservice.query.exception.NotFoundQueryException;

class InlineTimeFunctionVisitorTest {

    private static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-21T10:15:30.123Z"), ZoneOffset.UTC);
    private static final String NOW = "'2026-12-21T10:15:30.123Z'";
    private static final String TODAY = "'2026-12-21T23:59:59.999Z'";

    private Clock clock;

    @BeforeEach
    void setUp() {
        clock = CLOCK;
    }

    @DisplayName("An exception is thrown when")
    @Nested
    class UnhappyPaths {

        /**
         * Verify that an error is thrown if the first two arguments of the time function are both either {@code arg:today()} or {@code arg:now()}.
         */
        @DisplayName("the first two arguments are")
        @ParameterizedTest(name = "{0} and {1}")
        @CsvSource({"arg:today(), arg:today()", "arg:now(), arg:now()", "arg:today(), arg:now()", "arg:now(), arg:today()"})
        void testTimeFunctionWithOnlyInlineTimeFunctions(String firstArg, String secondArg) throws ParseException {
            String query = "filter:timeFunction(" + firstArg + ", " + secondArg + ", '-', '>', 1)";
            ASTJexlScript script = JexlASTHelper.parseJexlQuery(query);
            DatawaveFatalQueryException e = assertThrows(DatawaveFatalQueryException.class, () -> InlineTimeFunctionVisitor.replace(script, CLOCK), query);
            assertInstanceOf(BadRequestQueryException.class, e.getCause());
            assertTrue(e.getCause().getMessage().contains("requires at least one field as its first or second argument"));
        }

        @DisplayName("an unknown inline arg function is given")
        @Test
        void testUnknownArgFunction() throws ParseException {
            ASTJexlScript script = JexlASTHelper.parseJexlQuery("filter:timeFunction(EVENT_DATE, arg:yesterday(), '-', '>', 1)");
            DatawaveFatalQueryException e = assertThrows(DatawaveFatalQueryException.class, () -> InlineTimeFunctionVisitor.replace(script, CLOCK));
            assertInstanceOf(NotFoundQueryException.class, e.getCause());
            assertEquals("Function not found. arg:yesterday", e.getCause().getMessage());
        }

        @DisplayName("arguments are given to")
        @ParameterizedTest(name = "{0}")
        @ValueSource(strings = {"arg:today", "arg:now"})
        void testArgFunctionWithArguments(String function) throws ParseException {
            String functionWithArg = function + "(1)";
            String query = "filter:timeFunction(EVENT_DATE, " + functionWithArg + ", '-', '>', 1)";
            ASTJexlScript script = JexlASTHelper.parseJexlQuery(query);
            DatawaveFatalQueryException e = assertThrows(DatawaveFatalQueryException.class, () -> InlineTimeFunctionVisitor.replace(script, CLOCK));
            assertInstanceOf(BadRequestQueryException.class, e.getCause());
            assertEquals("Invalid arguments to function. " + function + " does not accept arguments", e.getCause().getMessage());
        }
    }

    /**
     * Verify that {@code arg:today()} is substituted with the clock date at the end of the day.
     */
    @DisplayName("arg:today() is replaced with clock time at end of day")
    @Test
    void testToday() throws ParseException {
        assertResult("filter:timeFunction(EVENT_DATE, arg:today(), '-', '>', 1)", "filter:timeFunction(EVENT_DATE, " + TODAY + ", '-', '>', 1)");
    }

    /**
     * Verify that {@code arg:now()} is substituted with the clock date at the clock time.
     */
    @DisplayName("arg:now() is replaced with clock time")
    @Test
    void testNow() throws ParseException {
        assertResult("filter:timeFunction(arg:now(), EVENT_DATE, '-', '>', 1)", "filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', 1)");
    }

    /**
     * Verify that the milliseconds are retained when they are zero, since the date must match a format known to {@code filter:timeFunction}.
     */
    @DisplayName("arg:now() retains zero milliseconds")
    @Test
    void testNowWithZeroMilliseconds() throws ParseException {
        givenClock(Clock.fixed(Instant.parse("2026-12-21T10:15:00Z"), ZoneOffset.UTC));
        assertResult("filter:timeFunction(arg:now(), EVENT_DATE, '-', '>', 1)", "filter:timeFunction('2026-12-21T10:15:00.000Z', EVENT_DATE, '-', '>', 1)");
    }

    /**
     * Verify that literal dates are not modified.
     */
    @DisplayName("Literal dates are unchanged")
    @ParameterizedTest(name = "{0}")
    @ValueSource(strings = {"20211006", "'20211006'"})
    void testLiteralDatesAreUnchanged(String date) throws ParseException {
        String query = "filter:timeFunction(EVENT_DATE, " + date + ", '-', '<', 172800000)";
        assertResult(query, query);
    }

    /**
     * Verify we can use {@code arg:today()} and {@code arg:now()} in the same query when they are used in different time functions.
     */
    @DisplayName("arg:now() and arg:today() can be used in the same query in separate time functions")
    @Test
    void testNowAndTodayCanBeUsedInSeparateTimeFunctions() throws ParseException {
        String query = "filter:timeFunction(A, arg:today(), '-', '>', 1) && filter:timeFunction(arg:now(), B, '-', '>', 1)";
        String expected = "filter:timeFunction(A, " + TODAY + ", '-', '>', 1) && filter:timeFunction(" + NOW + ", B, '-', '>', 1)";
        assertResult(query, expected);
    }

    /**
     * Verify that {@code arg:now()} and {@code arg:today()} are resolved from the same clock time.
     */
    @DisplayName("arg:now() and arg:today() are resolved from same clock time")
    @Test
    void testMultipleFunctionsResolveToSameInstant() throws ParseException {
        // Create a clock that advances by one second each time it is read.
        Clock advancing = new Clock() {
            private Instant instant = CLOCK.instant();

            @Override
            public ZoneId getZone() {
                return ZoneOffset.UTC;
            }

            @Override
            public Clock withZone(ZoneId zone) {
                return this;
            }

            @Override
            public Instant instant() {
                Instant current = instant;
                instant = instant.plusSeconds(1);
                return current;
            }
        };

        givenClock(advancing);

        String query = "filter:timeFunction(A, arg:now(), '-', '>', 1) && filter:timeFunction(B, arg:now(), '-', '>', 1)";
        String expected = "filter:timeFunction(A, " + NOW + ", '-', '>', 1) && filter:timeFunction(B, " + NOW + ", '-', '>', 1)";
        assertResult(query, expected);
    }

    @DisplayName("A filter:timeFunction without arg:now() or arg:today() is unchanged")
    @Test
    void testQueryWithoutInlineFunctionsIsUnchanged() throws ParseException {
        String query = "FOO == 'bar' && filter:timeFunction(EVENT_DATE, BIRTH_DATE, '-', '>', 1)";
        String expected = "FOO == 'bar' && filter:timeFunction(EVENT_DATE, BIRTH_DATE, '-', '>', 1)";
        assertResult(query, expected);
    }

    @DisplayName("Non filter:timeFunction functions are unchanged")
    @Test
    void testOtherNamespacesAreUnchanged() throws ParseException {
        String query = "FOO == 'bar' && filter:includeRegex(FOO, 'ba.*')";
        String expected = "FOO == 'bar' && filter:includeRegex(FOO, 'ba.*')";
        assertResult(query, expected);
    }

    private void givenClock(Clock clock) {
        this.clock = clock;
    }

    private void assertResult(String query, String expected) throws ParseException {
        ASTJexlScript script = JexlASTHelper.parseJexlQuery(query);
        ASTJexlScript result = InlineTimeFunctionVisitor.replace(script, this.clock);

        JexlNodeAssert.assertThat(result).hasExactQueryString(expected).hasValidLineage();
        // the original script must not be modified
        JexlNodeAssert.assertThat(script).isEqualTo(query).hasValidLineage();
    }
}
