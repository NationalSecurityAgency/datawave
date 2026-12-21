package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;

import org.apache.accumulo.core.data.Key;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.FieldSource;

import datawave.data.type.DateType;
import datawave.data.type.GeometryType;
import datawave.data.type.HexStringType;
import datawave.data.type.IpAddressType;
import datawave.data.type.LcNoDiacriticsListType;
import datawave.data.type.LcNoDiacriticsType;
import datawave.data.type.LcType;
import datawave.data.type.NoOpType;
import datawave.data.type.NumberListType;
import datawave.data.type.NumberType;
import datawave.data.type.Type;
import datawave.query.util.TypeMetadata;

class AttributeFactoryConstructionTest {
    private static final Key KEY = new Key("row", "ingest\0uid", "FIELD", "A&B", 123456789L);

    // @formatter:off
    private static final Object[][] VALID_VALUES = {
            {NoOpType.class, ""},
            {NoOpType.class, "Raw Value"},
            {NoOpType.class, "line\nwith\0separators"},
            {NoOpType.class, "École 東京 😀"},
            {LcType.class, "MiXeD"},
            {LcType.class, "already lowercase"},
            {LcType.class, "ÄÖÜ"},
            {LcNoDiacriticsType.class, ""},
            {LcNoDiacriticsType.class, "École 東京"},
            {LcNoDiacriticsType.class, "a\u0301"},
            {LcNoDiacriticsType.class, "İstanbul Straße 😀"},
            {NumberType.class, "0"},
            {NumberType.class, "-0.001"},
            {NumberType.class, "123.45"},
            {NumberType.class, "1000000000"},
            {DateType.class, "2026-12-08"},
            {DateType.class, "2026-12-08T12:34:56.789Z"},
            {IpAddressType.class, "192.0.2.10"},
            {IpAddressType.class, "::1"},
            {IpAddressType.class, "2001:db8::1"},
            {HexStringType.class, "a1b2c3"},
            {HexStringType.class, "ABCDEF"},
            {LcNoDiacriticsListType.class, "École,Café"},
            {LcNoDiacriticsListType.class, "ONE,TWO,THREE"},
            {NumberListType.class, "1,2,3"},
            {NumberListType.class, "-1,0,0.5,1000"},
            {GeometryType.class, "POINT (10 10)"},
            {GeometryType.class, "LINESTRING (0 0, 1 1)"},
            {CustomType.class, ""},
            {CustomType.class, "Custom Value"}
    };

    private static final Object[][] CONSTRUCTOR_FAILURES = {
            {MissingConstructor.class, NoSuchMethodException.class},
            {PrivateConstructor.class, IllegalAccessException.class},
            {ThrowingConstructor.class, InvocationTargetException.class}
    };

    private static final Class<?>[] INVALID_VALUES = {
            NumberType.class,
            DateType.class,
            RejectingType.class
    };
    // @formatter:on

    @ParameterizedTest
    @FieldSource("VALID_VALUES")
    void createsFreshTypesWithTheSameNormalizedValues(Class<?> typeClass, String value) throws Exception {
        AttributeFactory factory = factory(typeClass);
        Type<?> expected = (Type<?>) typeClass.getDeclaredConstructor().newInstance();
        expected.setDelegateFromString(value);
        for (boolean toKeep : new boolean[] {false, true}) {
            TypeAttribute<?> first = (TypeAttribute<?>) factory.create("FIELD", value, KEY, toKeep);
            TypeAttribute<?> second = (TypeAttribute<?>) factory.create("FIELD", value, KEY, toKeep);
            assertEquals(typeClass, first.getType().getClass());
            assertEquals(expected.getDelegateAsString(), first.getType().getDelegateAsString());
            assertEquals(expected.getNormalizedValue(), first.getType().getNormalizedValue());
            assertEquals(new Key("row", "ingest\0uid", "", "A&B", 123456789L), first.getMetadata());
            assertEquals(toKeep, first.isToKeep());
            assertNotSame(first.getType(), second.getType());
        }
    }

    @Test
    void honorsDefaultAndCompositeTypes() {
        AttributeFactory defaultFactory = new AttributeFactory(new TypeMetadata(), LcNoDiacriticsType.class.getName());
        TypeAttribute<?> defaultValue = (TypeAttribute<?>) defaultFactory.create("FIELD", "Café", KEY, true);
        assertEquals(LcNoDiacriticsType.class, defaultValue.getType().getClass());
        assertEquals("cafe", defaultValue.getType().getNormalizedValue());
        TypeAttribute<?> composite = (TypeAttribute<?>) factory(NumberType.class).create("FIELD", "not a number", KEY, true, true);
        assertEquals(NoOpType.class, composite.getType().getClass());
        assertEquals("not a number", composite.getType().getDelegateAsString());
    }

    @Test
    void preservesKeepersForFieldsWithMultipleTypes() {
        TypeMetadata metadata = new TypeMetadata();
        metadata.put("FIELD", "ingest", NoOpType.class.getName());
        metadata.put("FIELD", "ingest", LcNoDiacriticsType.class.getName());
        metadata.put("FIELD", "ingest", NumberType.class.getName());
        AttributeFactory factory = new AttributeFactory(metadata);
        for (boolean toKeep : new boolean[] {false, true}) {
            Attributes attributes = (Attributes) factory.create("FIELD", "123", KEY, toKeep);
            assertEquals(3, attributes.getAttributes().size());
            for (Attribute<?> attribute : attributes.getAttributes()) {
                Class<?> type = ((TypeAttribute<?>) attribute).getType().getClass();
                assertEquals(toKeep && type == NumberType.class, attribute.isToKeep());
            }
        }
    }

    @ParameterizedTest
    @FieldSource("INVALID_VALUES")
    void invalidNormalizationStillFallsBackToNoOp(Class<?> typeClass) {
        TypeAttribute<?> attribute = (TypeAttribute<?>) factory(typeClass).create("FIELD", "not a valid value", KEY, false);
        assertEquals(NoOpType.class, attribute.getType().getClass());
        assertEquals("not a valid value", attribute.getType().getDelegateAsString());
        assertEquals(false, attribute.isToKeep());
    }

    @ParameterizedTest
    @FieldSource("CONSTRUCTOR_FAILURES")
    void constructorFailuresKeepTheirOriginalCauses(Class<?> typeClass, Class<?> causeClass) {
        RuntimeException failure = assertThrows(RuntimeException.class, () -> factory(typeClass).create("FIELD", "value", KEY, true));
        assertEquals(causeClass, failure.getCause().getClass());
    }

    @Test
    void otherNormalizationFailuresAreStillErrors() {
        RuntimeException failure = assertThrows(RuntimeException.class, () -> factory(FailingType.class).create("FIELD", "value", KEY, true));
        assertInstanceOf(IllegalArgumentException.class, failure.getCause());
        assertInstanceOf(IllegalStateException.class, failure.getCause().getCause());
    }

    @Test
    void preservesSubclassAttributeCreation() {
        AttributeFactory factory = new AttributeFactory(new TypeMetadata()) {
            @Override
            protected Attribute<?> getAttribute(Class<?> type, String field, String value, Key key, boolean toKeep) {
                return new PreNormalizedAttribute("CUSTOM " + value, key, toKeep);
            }
        };
        Attribute<?> attribute = factory.create("FIELD", "value", KEY, true);
        assertInstanceOf(PreNormalizedAttribute.class, attribute);
        assertEquals("CUSTOM value", attribute.getData());
    }

    @Test
    void preservesSameNameClassesFromAnotherLoader() throws Exception {
        byte[] definition;
        try (InputStream input = NoOpType.class.getResourceAsStream("NoOpType.class")) {
            definition = input.readAllBytes();
        }
        Class<?> shadow = new ClassLoader(NoOpType.class.getClassLoader()) {
            Class<?> define() {
                return defineClass(NoOpType.class.getName(), definition, 0, definition.length);
            }
        }.define();
        TypeAttribute<?> attribute = (TypeAttribute<?>) new AttributeFactory(new TypeMetadata()).getAttribute(shadow, "FIELD", "value", KEY, true);
        assertEquals(shadow, attribute.getType().getClass());
        assertNotSame(NoOpType.class, attribute.getType().getClass());
        assertEquals("value", attribute.getType().getNormalizedValue());
    }

    private static AttributeFactory factory(Class<?> type) {
        TypeMetadata metadata = new TypeMetadata();
        metadata.put("FIELD", "ingest", type.getName());
        return new AttributeFactory(metadata);
    }

    public static class CustomType extends NoOpType {}

    public static class RejectingType extends NoOpType {
        @Override
        public void setDelegateFromString(String value) {
            throw new IllegalArgumentException("not a valid value");
        }
    }

    public static class FailingType extends NoOpType {
        @Override
        public void setDelegateFromString(String value) {
            throw new IllegalStateException("normalization failure");
        }
    }

    public static class MissingConstructor extends NoOpType {
        public MissingConstructor(String value) {
            super(value);
        }
    }

    public static class PrivateConstructor extends NoOpType {
        private PrivateConstructor() {}
    }

    public static class ThrowingConstructor extends NoOpType {
        public ThrowingConstructor() {
            throw new IllegalStateException("constructor failure");
        }
    }
}
