package datawave.data.type;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Arrays;
import java.util.List;
import java.util.function.Supplier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;

class NormalizedTextReuseTest {
    // @formatter:off
    private static final List<Supplier<BaseType<String>>> TYPE_FACTORIES = Arrays.asList(
            LcType::new,
            LcNoDiacriticsType::new
    );

    private static final String[] TEXT_VALUES = {
            "",
            " ",
            "ALREADY UPPERCASE",
            "already lowercase",
            "MiXeD CaSe 012345",
            "Café Ångström",
            "Cafe\u0301",
            "İstanbul",
            "Straße",
            "東京 \uD83D\uDE00"
    };
    // @formatter:on

    @ParameterizedTest
    @FieldSource("TYPE_FACTORIES")
    void reusesNormalizedValueAfterDelegateChanges(Supplier<BaseType<String>> factory) {
        BaseType<String> type = factory.get();
        for (String value : TEXT_VALUES) {
            type.setDelegate(value);
            assertEquals(type.normalize(value), type.normalize());
            assertSame(type.getNormalizedValue(), type.normalize());
            assertSame(type.normalize(), type.normalize());
            type.setDelegateFromString(value + " NEXT");
            assertEquals(type.normalize(value + " NEXT"), type.normalize());
            assertSame(type.getNormalizedValue(), type.normalize());
        }
    }

    @Test
    void reusesNormalizedValueFromStringConstructor() {
        for (BaseType<String> type : Arrays.asList(new LcType("Café"), new LcNoDiacriticsType("Café"))) {
            assertSame(type.getNormalizedValue(), type.normalize());
        }
    }

    @ParameterizedTest
    @FieldSource("TYPE_FACTORIES")
    void recomputesAfterExplicitNormalizedValueChanges(Supplier<BaseType<String>> factory) {
        BaseType<String> type = factory.get();
        type.setDelegate("Café");
        String expected = type.normalize("Café");
        type.setNormalizedValue("CUSTOM INDEX VALUE");
        assertEquals("CUSTOM INDEX VALUE", type.getNormalizedValue());
        assertEquals(expected, type.normalize());
        type.setNormalizedValue(null);
        assertEquals(expected, type.normalize());
        assertNull(type.getNormalizedValue());
        type.normalizeAndSetNormalizedValue("ANOTHER DELEGATE");
        assertEquals(type.normalize("ANOTHER DELEGATE"), type.getNormalizedValue());
        assertEquals(expected, type.normalize());
        type.setDelegate("NEW VALUE");
        assertSame(type.getNormalizedValue(), type.normalize());
    }

    @ParameterizedTest
    @FieldSource("TYPE_FACTORIES")
    void reusesNormalizedValueAfterKryoRead(Supplier<BaseType<String>> factory) {
        BaseType<String> type = factory.get();
        type.setDelegate("Café 東京");
        try (Output output = new Output(4096)) {
            type.write(new Kryo(), output);
            type.setDelegate("OLD VALUE");
            try (Input input = new Input(output.toBytes())) {
                type.read(new Kryo(), input);
            }
        }
        assertEquals(type.normalize("Café 東京"), type.normalize());
        assertSame(type.getNormalizedValue(), type.normalize());
    }

    @ParameterizedTest
    @FieldSource("TYPE_FACTORIES")
    void preservesExplicitNormalizedValueAfterJavaRoundTrip(Supplier<BaseType<String>> factory) throws Exception {
        BaseType<String> type = factory.get();
        type.setDelegate("Café");
        type.setNormalizedValue("CUSTOM INDEX VALUE");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
            output.writeObject(type);
        }
        try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
            BaseType<?> restored = (BaseType<?>) input.readObject();
            assertEquals("CUSTOM INDEX VALUE", restored.getNormalizedValue());
            assertEquals(type.normalize(), restored.normalize());
        }
    }

    @Test
    void recomputesAfterFailedDelegateNormalization() {
        LcType type = new LcType("OLD VALUE");
        assertThrows(NullPointerException.class, () -> type.setDelegate(null));
        assertThrows(NullPointerException.class, type::normalize);
        type.setDelegate("NEW VALUE");
        assertSame(type.getNormalizedValue(), type.normalize());
        LcNoDiacriticsType nullable = new LcNoDiacriticsType("OLD VALUE");
        nullable.setDelegate(null);
        assertNull(nullable.normalize());
    }

    @ParameterizedTest
    @FieldSource("TYPE_FACTORIES")
    @SuppressWarnings({"rawtypes", "unchecked"})
    void preservesDelegateAndNormalizationAfterInvalidRawSet(Supplier<BaseType<String>> factory) {
        Type raw = factory.get();
        raw.setDelegate("OLD VALUE");
        String normalized = raw.getNormalizedValue();

        assertThrows(ClassCastException.class, () -> raw.setDelegate(123));

        assertEquals("OLD VALUE", raw.getDelegate());
        assertSame(normalized, raw.normalize());
    }

    @Test
    void recomputesForSubclassesWithMutableDelegates() {
        class MutableText extends LcNoDiacriticsType {
            void changeDelegate() {
                delegate = "NEW VALUE";
            }
        }
        // A subclass may mutate protected fields without calling BaseType setters.
        MutableText type = new MutableText();
        type.setDelegate("OLD VALUE");
        type.changeDelegate();
        assertEquals(type.normalize("NEW VALUE"), type.normalize());
        assertEquals(type.normalize("OLD VALUE"), type.getNormalizedValue());
    }
}
