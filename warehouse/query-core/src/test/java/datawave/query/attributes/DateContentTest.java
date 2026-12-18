package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Calendar;
import java.util.Collections;
import java.util.Date;

import org.apache.accumulo.core.data.Key;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

import datawave.data.normalizer.DateNormalizer;

public class DateContentTest extends AttributeTest {

    // @formatter:off
    private static final String[] VALID_DATES = {
            // Existing empty-string and numeric timestamp behavior.
            "",
            "0",
            "1",
            "1796169600123",
            // Every supported textual format.
            "Wed Dec 02 12:34:56 GMT 2026",
            "Wed Dec 02 12:34:56 +00:00 2026",
            "2026-12-02T12:34:56.789Z",
            "20261202123456",
            "2026-12-02 12:34:56GMT",
            "2026-12-02 12:34:56Z",
            "2026-12-02 12:34:56",
            "2026-12-02",
            "2026-12-02T12|34",
            "2026-12-02T12:34:56Z",
            "2026-12-02t12:34:56z",
            "2026-12-02T12:34:56+00:00",
            "2026-12-02T12:34:56.1234567",
            // Nonzero offsets, precision boundaries, and leap/calendar boundaries.
            "2026-12-02T12:34:56+05:00",
            "2026-12-02T12:34:56-07:00",
            "2026-12-02T12:34:56+05:30",
            "2026-12-02T12:34:56.000Z",
            "2026-12-02T12:34:56.001Z",
            "2026-12-02T12:34:56.999Z",
            "2026-12-02T12:34:56.1234567Z",
            "1970-01-01T00:00:00.000Z",
            "1999-12-31T23:59:59.999Z",
            "2000-01-01T00:00:00.000Z",
            "2000-02-29T23:59:59.999Z",
            "2024-02-29",
            "2026-12-31T23:59:59.999Z"
    };

    private static final String[] INVALID_DATES = {
            " ",
            "not-a-date",
            "2026/12/02",
            "2026-12-02 trailing text",
            "2026-12-02T12:34:56.invalidZ",
            "2026-12-02T12:34:56+not-an-offset",
            "date=2026-12-02",
            "99999999999999"
    };
    // @formatter:on

    @ParameterizedTest
    @FieldSource("VALID_DATES")
    public void preserveParsedAndNormalizedValues(String input) {
        DateNormalizer normalizer = new DateNormalizer();
        Date expectedDate = normalizer.denormalize(input);
        String expectedNormalized = normalizer.normalize(input);
        Key metadata = new Key("shard", "datatype\0uid", "field", "A&B", 123456789L);
        DateContent original = new DateContent(input, metadata, true);
        for (Attribute<?> attribute : new Attribute<?>[] {original, serialize(original), serializeKryo(original)}) {
            assertEquals(expectedDate, ((Calendar) attribute.getData()).getTime());
            assertEquals(expectedNormalized, attribute.visit(Collections.singleton("DATE"), null).iterator().next().getNormalizedValue());
            assertEquals(original.getColumnVisibility(), attribute.getColumnVisibility());
            assertEquals(original.getTimestamp(), attribute.getTimestamp());
        }
    }

    @Test
    public void preserveDateConstructorBehavior() {
        Date date = new Date(1796169600123L);
        DateContent attribute = new DateContent(date, null, true);
        assertEquals(date, ((Calendar) attribute.getData()).getTime());
        assertEquals(new DateNormalizer().normalize(date.toString()),
                        attribute.visit(Collections.singleton("DATE"), null).iterator().next().getNormalizedValue());
    }

    @ParameterizedTest
    @FieldSource("INVALID_DATES")
    public void rejectInvalidDates(String input) {
        assertThrows(IllegalArgumentException.class, () -> new DateContent(input, null, true));
    }
}
