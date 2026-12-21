package datawave.query.jexl.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;

import org.junit.jupiter.api.Test;

class ArgumentFunctionsTest {

    @Test
    void testTodayIsLastMillisecondOfDayInGmt() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-21T10:15:30.123Z"), ZoneOffset.UTC);
        assertEquals(Instant.parse("2026-12-21T23:59:59.999Z").toEpochMilli(), ArgumentFunctions.today(clock));
    }

    @Test
    void testTodayAtStartOfDay() {
        Clock clock = Clock.fixed(Instant.parse("2026-12-21T00:00:00.000Z"), ZoneOffset.UTC);
        assertEquals(Instant.parse("2026-12-21T23:59:59.999Z").toEpochMilli(), ArgumentFunctions.today(clock));
    }

    @Test
    void testTodayIgnoresClockZone() {
        // 2026-12-21T23:30Z is already 2026-12-22 in Tokyo, but the GMT day is still 2026-12-21
        Clock clock = Clock.fixed(Instant.parse("2026-12-21T23:30:00.000Z"), ZoneId.of("Asia/Tokyo"));
        assertEquals(Instant.parse("2026-12-21T23:59:59.999Z").toEpochMilli(), ArgumentFunctions.today(clock));
    }

    @Test
    void testNow() {
        Instant instant = Instant.parse("2026-12-21T10:15:30.123Z");
        assertEquals(instant.toEpochMilli(), ArgumentFunctions.now(Clock.fixed(instant, ZoneId.of("America/New_York"))));
    }
}
