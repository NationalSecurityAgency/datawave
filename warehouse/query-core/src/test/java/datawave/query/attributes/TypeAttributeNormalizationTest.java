package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.Arrays;
import java.util.Collections;
import java.util.Date;
import java.util.stream.Collectors;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

import datawave.data.type.BaseType;
import datawave.data.type.DateType;
import datawave.data.type.LcNoDiacriticsListType;
import datawave.data.type.LcNoDiacriticsType;
import datawave.data.type.LcType;
import datawave.query.jexl.DatawaveJexlContext;

class TypeAttributeNormalizationTest extends AttributeTest {
    // @formatter:off
    private static final String[] TEXT_VALUES = {
            "",
            "ASCII MIXED Case",
            "Café Ångström",
            "Cafe\u0301",
            "İstanbul Straße",
            "東京 \uD83D\uDE00"
    };
    // @formatter:on

    @ParameterizedTest
    @FieldSource("TEXT_VALUES")
    void visitsUseCurrentNormalizationAcrossRoundTrips(String value) {
        for (BaseType<String> type : Arrays.asList(new LcType(value), new LcNoDiacriticsType(value))) {
            TypeAttribute<String> original = new TypeAttribute<>(type, null, true);
            for (TypeAttribute<?> attribute : Arrays.asList(original, (TypeAttribute<?>) serialize(original), (TypeAttribute<?>) serializeKryo(original))) {
                assertSame(attribute.getType().getNormalizedValue(), visitedNormalizedValue(attribute));
            }
            type.setDelegate(value + " NEXT");
            assertEquals(type.normalize(value + " NEXT"), visitedNormalizedValue(original));
            type.setNormalizedValue("CUSTOM INDEX VALUE");
            assertEquals(type.normalize(value + " NEXT"), visitedNormalizedValue(original));
        }
    }

    @Test
    void populatesContextWithNormalizedTextAndOriginalDelegate() {
        Document document = new Document();
        document.put("TEXT", new TypeAttribute<>(new LcNoDiacriticsType("Café"), null, true));
        DatawaveJexlContext context = new DatawaveJexlContext();
        document.visit(Collections.singleton("TEXT"), context);
        ValueTuple tuple = ((Iterable<ValueTuple>) context.get("TEXT")).iterator().next();
        assertEquals("cafe", tuple.getNormalizedValue());
        assertEquals("Café", ((LcNoDiacriticsType) tuple.getValue()).getDelegate());
    }

    @Test
    void visitsRecomputeAfterDateDelegateMutation() {
        DateType type = new DateType("2026-12-02T12:34:56.789Z");
        TypeAttribute<Date> attribute = new TypeAttribute<>(type, null, true);
        type.getDelegate().setTime(type.getDelegate().getTime() + 86400000L);
        assertEquals(type.normalize(), visitedNormalizedValue(attribute));
    }

    @Test
    void visitsReturnAllNormalizedListValues() {
        LcNoDiacriticsListType type = new LcNoDiacriticsListType();
        type.setDelegateFromString("Café,École,東京");
        TypeAttribute<String> attribute = new TypeAttribute<>(type, null, true);
        assertEquals(type.getNormalizedValues(),
                        attribute.visit(Collections.singleton("LIST"), null).stream().map(tuple -> tuple.getNormalizedValue()).collect(Collectors.toList()));
    }

    private static Object visitedNormalizedValue(TypeAttribute<?> attribute) {
        return attribute.visit(Collections.singleton("TEXT"), null).iterator().next().getNormalizedValue();
    }
}
