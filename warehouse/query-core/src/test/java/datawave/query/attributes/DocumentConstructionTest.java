package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;

import org.apache.accumulo.core.data.Key;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;

import datawave.data.type.DatawaveTypeIndex;
import datawave.data.type.NoOpType;

class DocumentConstructionTest {
    private static final Key KEY = new Key("shard", "datatype\0uid", "", "A&B", 123L);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesBuiltInsAndExtensionClasses(boolean writable) throws IOException {
        Document document = new Document(KEY, true, false);
        document.put(Document.DOCKEY_FIELD_NAME, new DocumentKey(KEY, true));
        document.put("TEXT", new Content("text", KEY, true));
        document.put("TYPE", new TypeAttribute<>(new NoOpType("typed"), KEY, true));
        document.put("MANY", new Content("first", KEY, true));
        document.put("MANY", new Content("second", KEY, true));
        document.put("EXT_CONTENT", new ExtensionContent("extension"));
        document.put("EXT_TYPE", new TypeAttribute<>(new ExtensionType("extension"), KEY, false));
        assertEquals(0, DatawaveAttributeIndex.getAttributeIndex(ExtensionContent.class.getName()));
        assertEquals(0, DatawaveTypeIndex.getIndexForTypeName(ExtensionType.class.getName()));

        byte[] bytes = write(document, writable);
        Document restored = read(bytes, writable);
        assertInstanceOf(ExtensionContent.class, restored.get("EXT_CONTENT"));
        assertInstanceOf(ExtensionType.class, ((TypeAttribute<?>) restored.get("EXT_TYPE")).getType());
        assertInstanceOf(Attributes.class, restored.get("MANY"));
        assertArrayEquals(bytes, write(restored, writable));
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void preservesMissingAttributeConstructorFailures(boolean writable, boolean multivalue) throws IOException {
        Document document = new Document(KEY, true, false);
        document.put("BROKEN", new MissingDefaultContent("first"));
        if (multivalue) {
            document.put("BROKEN", new MissingDefaultContent("second"));
        }
        byte[] bytes = write(document, writable);
        Class<? extends Throwable> failureType = writable ? IOException.class : RuntimeException.class;
        Throwable failure = assertThrows(failureType, () -> read(bytes, writable));
        assertInstanceOf(NoSuchMethodException.class, failure.getCause());
    }

    @ParameterizedTest
    @CsvSource({"false,missing", "true,missing", "false,private", "true,private", "false,throwing", "true,throwing"})
    void preservesTypeFallbackWhenConstructionFails(boolean writable, String failure) throws IOException {
        NoOpType type;
        switch (failure) {
            case "missing":
                type = new MissingDefaultType("delegate");
                break;
            case "private":
                type = new PrivateDefaultType("delegate");
                break;
            case "throwing":
                type = new ThrowingDefaultType("delegate");
                break;
            default:
                throw new AssertionError(failure);
        }
        Document document = new Document(KEY, true, false);
        document.put("TYPE", new TypeAttribute<>(type, KEY, false));
        Document restored = read(write(document, writable), writable);
        TypeAttribute<?> attribute = (TypeAttribute<?>) restored.get("TYPE");
        assertEquals(NoOpType.class, attribute.getType().getClass());
        assertEquals("delegate", attribute.getType().getDelegate());
        assertEquals(false, attribute.isToKeep());
    }

    private static byte[] write(Document document, boolean writable) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        if (writable) {
            try (DataOutputStream output = new DataOutputStream(bytes)) {
                document.write(output);
            }
        } else {
            try (Output output = new Output(bytes)) {
                document.write(new Kryo(), output);
            }
        }
        return bytes.toByteArray();
    }

    private static Document read(byte[] bytes, boolean writable) throws IOException {
        Document document = new Document();
        if (writable) {
            try (DataInputStream input = new DataInputStream(new ByteArrayInputStream(bytes))) {
                document.readFields(input);
            }
        } else {
            try (Input input = new Input(bytes)) {
                document.read(new Kryo(), input);
            }
        }
        return document;
    }

    public static class ExtensionContent extends Content {
        public ExtensionContent() {
            super();
        }

        public ExtensionContent(String value) {
            super(value, KEY, true);
        }
    }

    public static class MissingDefaultContent extends Content {
        public MissingDefaultContent(String value) {
            super(value, KEY, true);
        }
    }

    public static class ExtensionType extends NoOpType {
        public ExtensionType() {}

        public ExtensionType(String value) {
            super(value);
        }
    }

    public static class MissingDefaultType extends NoOpType {
        public MissingDefaultType(String value) {
            super(value);
        }
    }

    public static class PrivateDefaultType extends NoOpType {
        private PrivateDefaultType() {}

        public PrivateDefaultType(String value) {
            super(value);
        }
    }

    public static class ThrowingDefaultType extends NoOpType {
        public ThrowingDefaultType() {
            throw new IllegalStateException("constructor failure");
        }

        public ThrowingDefaultType(String value) {
            super(value);
        }
    }
}
