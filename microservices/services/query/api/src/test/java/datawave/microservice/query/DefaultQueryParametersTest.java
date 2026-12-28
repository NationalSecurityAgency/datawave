package datawave.microservice.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.text.ParseException;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.Date;
import java.util.TimeZone;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Dates are parsed in the JVM default time zone. These tests run with a default of America/New_York so that the zone offset and daylight saving rules are
 * exercised.
 */
public class DefaultQueryParametersTest {

    private static TimeZone originalTimeZone;

    @BeforeAll
    public static void setTimeZone() {
        originalTimeZone = TimeZone.getDefault();
        TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
    }

    @AfterAll
    public static void restoreTimeZone() {
        TimeZone.setDefault(originalTimeZone);
    }

    @Test
    public void testParseStartDateWithDateOnly() throws ParseException {
        assertEquals(date("2024-01-01T00:00:00.000-05:00"), DefaultQueryParameters.parseStartDate("20240101"));
    }

    @Test
    public void testParseEndDateWithDateOnly() throws ParseException {
        assertEquals(date("2024-01-01T23:59:59.999-05:00"), DefaultQueryParameters.parseEndDate("20240101"));
    }

    @Test
    public void testParseStartDateWithTime() throws ParseException {
        assertEquals(date("2024-01-01T12:34:56.000-05:00"), DefaultQueryParameters.parseStartDate("20240101 123456"));
    }

    @Test
    public void testParseEndDateWithTime() throws ParseException {
        assertEquals(date("2024-01-01T12:34:56.999-05:00"), DefaultQueryParameters.parseEndDate("20240101 123456"));
    }

    @Test
    public void testParseStartDateWithMillis() throws ParseException {
        assertEquals(date("2024-01-01T12:34:56.000-05:00"), DefaultQueryParameters.parseStartDate("20240101 123456.000"));
        assertEquals(date("2024-01-01T12:34:56.999-05:00"), DefaultQueryParameters.parseStartDate("20240101 123456.789"));
    }

    @Test
    public void testParseEndDateWithMillis() throws ParseException {
        assertEquals(date("2024-01-01T12:34:56.000-05:00"), DefaultQueryParameters.parseEndDate("20240101 123456.000"));
        assertEquals(date("2024-01-01T12:34:56.999-05:00"), DefaultQueryParameters.parseEndDate("20240101 123456.789"));
    }

    @Test
    public void testParseDateDuringDaylightSavingTime() throws ParseException {
        assertEquals(date("2024-07-04T00:00:00.000-04:00"), DefaultQueryParameters.parseStartDate("20240704"));
        assertEquals(date("2024-07-04T23:59:59.999-04:00"), DefaultQueryParameters.parseEndDate("20240704"));
    }

    @Test
    public void testParseDateUsesDefaultTimeAndMillis() throws ParseException {
        assertEquals(date("2024-02-29T08:15:30.999-05:00"), DefaultQueryParameters.parseDate("20240229", "081530", "250"));
        assertEquals(date("2024-02-29T08:15:30.000-05:00"), DefaultQueryParameters.parseDate("20240229", "081530", "000"));
    }

    @Test
    public void testParseDateIgnoresDefaultsWhenPresent() throws ParseException {
        assertEquals(date("2024-02-29T10:11:12.000-05:00"), DefaultQueryParameters.parseDate("20240229 101112.000", "081530", "250"));
        assertEquals(date("2024-02-29T10:11:12.000-05:00"), DefaultQueryParameters.parseDate("20240229 101112", "081530", "000"));
    }

    @Test
    public void testParseDateWithoutDefaults() throws ParseException {
        assertEquals(date("2024-01-01T12:34:56.000-05:00"), DefaultQueryParameters.parseDate("20240101 123456.000", null, null));
        assertEquals(date("2024-01-01T12:34:56.000-05:00"), DefaultQueryParameters.parseDate("20240101 123456.000", "", " "));
        assertEquals(date("2024-01-01T12:34:56.000-05:00"), DefaultQueryParameters.parseDate("20240101 123456", null, "000"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"001", "010", "500", "998", "999"})
    public void testParseDateWithFractionOfSecondEndsAtMillis999(String millis) throws ParseException {
        assertEquals(date("2024-01-01T00:00:00.999-05:00"), DefaultQueryParameters.parseStartDate("20240101 000000." + millis));
        assertEquals(date("2024-01-01T12:34:56.999-05:00"), DefaultQueryParameters.parseEndDate("20240101 123456." + millis));
        assertEquals(date("2024-01-01T12:34:56.999-05:00"), DefaultQueryParameters.parseDate("20240101 123456." + millis, null, null));
        assertEquals(date("2024-01-01T12:34:56.999-05:00"), DefaultQueryParameters.parseDate("20240101 123456", null, millis));
    }

    @ParameterizedTest
    @ValueSource(strings = {"20240101", "20240101 123456"})
    public void testParseDateWithoutDefaultsRequiresFullFormat(String str) {
        assertParseFails(str, null, null);
        assertParseFails(str, "", " ");
    }

    @Test
    public void testParseDateWithDefaultTimeButNoDefaultMillis() {
        assertParseFails("20240101", "120000", null);
    }

    @Test
    public void testPlus24Hours() throws ParseException {
        Date before = Date.from(ZonedDateTime.now().plusDays(1).toInstant());
        Date start = DefaultQueryParameters.parseStartDate("+24Hours");
        Date end = DefaultQueryParameters.parseEndDate("+24Hours");
        Date neither = DefaultQueryParameters.parseDate("+24Hours", null, null);
        Date after = Date.from(ZonedDateTime.now().plusDays(1).toInstant());
        for (Date d : new Date[] {start, end, neither}) {
            assertTrue(!d.before(before) && !d.after(after), d + " is not between " + before + " and " + after);
        }
    }

    @Test
    public void testParseDateFailureMessage() {
        RuntimeException e = assertThrows(RuntimeException.class, () -> DefaultQueryParameters.parseStartDate("20240230"));
        assertEquals(RuntimeException.class, e.getClass());
        assertEquals("Unable to parse date 20240230 000000.000 with format yyyyMMdd HHmmss.SSS", e.getMessage());
    }

    @ParameterizedTest
    @ValueSource(strings = {"20230229", "20241301", "20240100", "20240132", "20240101 240000", "20240101 126000", "20240101 123460", "00000101", "2024-01-01",
            "20240101T123456", "not a date", ""})
    public void testParseDateRejectsInvalidDates(String str) {
        assertParseFails(str, "000000", "000");
    }

    @Test
    public void testParseDateRejectsMillisOutOfRange() {
        assertParseFails("20240101 123456.1000", null, null);
    }

    @Test
    public void testParseDateRejectsTimeInDaylightSavingGap() {
        // 02:30 did not happen in America/New_York on 2024-03-10
        assertParseFails("20240310 023000.000", null, null);
    }

    @Test
    public void testParseDateUsesStandardTimeInDaylightSavingOverlap() throws ParseException {
        // 01:30 happened twice in America/New_York on 2024-11-03, the second time in standard time
        assertEquals(date("2024-11-03T01:30:00.000-05:00"), DefaultQueryParameters.parseDate("20241103 013000.000", null, null));
    }

    @Test
    public void testParseDateWithNull() {
        assertThrows(NullPointerException.class, () -> DefaultQueryParameters.parseDate(null, "000000", "000"));
    }

    @Test
    public void testFormatDateRoundTrip() throws ParseException {
        Date d = date("2024-07-04T13:14:15.999-04:00");
        assertEquals("20240704 131415.999", DefaultQueryParameters.formatDate(d));
        assertEquals(d, DefaultQueryParameters.parseDate(DefaultQueryParameters.formatDate(d), null, null));
    }

    private static void assertParseFails(String str, String defaultTime, String defaultMillisec) {
        RuntimeException e = assertThrows(RuntimeException.class, () -> DefaultQueryParameters.parseDate(str, defaultTime, defaultMillisec));
        assertEquals(RuntimeException.class, e.getClass());
        assertTrue(e.getMessage().startsWith("Unable to parse date "), e.getMessage());
    }

    private static Date date(String isoOffsetDateTime) {
        return Date.from(OffsetDateTime.parse(isoOffsetDateTime).toInstant());
    }
}
