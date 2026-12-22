package datawave.query.function.serializer;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.util.AbstractMap.SimpleImmutableEntry;
import java.util.Map.Entry;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Output;

import datawave.data.type.LcNoDiacriticsType;
import datawave.query.DocumentSerialization;
import datawave.query.attributes.Content;
import datawave.query.attributes.Document;
import datawave.query.attributes.DocumentKey;
import datawave.query.attributes.TypeAttribute;
import datawave.query.function.deserializer.KryoDocumentDeserializer;

class KryoDocumentSerializerTest {
    private static final Key KEY = new Key("20261202_0", "datatype\0uid", "", "PUBLIC&(A|B)", 1796169600123L);

    @ParameterizedTest
    @CsvSource({"32,4", "32,32", "32,256", "512,4", "512,32", "512,256", "8192,4", "8192,32", "8192,256"})
    void preservesWireBytesAndReturnedArrayOwnership(int valueSize, int fields) {
        KryoDocumentSerializer serializer = new KryoDocumentSerializer();
        Document document = document(valueSize, fields);
        byte[] expected = legacySerialize(document);
        byte[] result = serializer.serialize(document);
        assertArrayEquals(expected, result);

        // A much smaller document must not include trailing bytes from the previous write.
        assertArrayEquals(legacySerialize(new Document()), serializer.serialize(new Document()));
        assertArrayEquals(expected, result);

        // Reusing the retained capacity must not change either previously returned array.
        byte[] repeated = serializer.serialize(document);
        assertArrayEquals(expected, repeated);
        repeated[0] ^= 1;
        assertArrayEquals(expected, result);
        assertArrayEquals(expected, serializer.serialize(document));
        assertRoundTrip(expected, result);
    }

    @Test
    void preservesUnicodeAndNestedContent() {
        Document document = new Document(KEY, true, false);
        document.put("TEXT", new Content("Café 東京 \uD83D\uDE00".repeat(2048), KEY, false, new Content("source", KEY, true)));
        KryoDocumentSerializer serializer = new KryoDocumentSerializer();
        byte[] expected = legacySerialize(document);
        byte[] actual = serializer.serialize(document);
        assertArrayEquals(expected, actual);
        assertRoundTrip(expected, actual);
    }

    @Test
    void recoversAfterPartialWriteFailure() {
        KryoDocumentSerializer serializer = new KryoDocumentSerializer();
        Document valid = document(32, 4);
        byte[] previous = serializer.serialize(valid);
        byte[] expected = previous.clone();
        IllegalStateException failure = new IllegalStateException("partial write");
        Document failing = new Document() {
            @Override
            public void write(Kryo kryo, Output output) {
                output.writeBytes(new byte[16384]);
                throw failure;
            }
        };

        assertEquals(failure, assertThrows(IllegalStateException.class, () -> serializer.serialize(failing)));
        assertArrayEquals(expected, previous);
        assertArrayEquals(legacySerialize(valid), serializer.serialize(valid));
        assertArrayEquals(legacySerialize(new Document()), serializer.serialize(new Document()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void preservesFramingCompressionAndValueOwnership(boolean compress) {
        KryoDocumentSerializer serializer = new KryoDocumentSerializer(false, compress);
        DocumentSerializer legacy = new DocumentSerializer(false, compress) {
            @Override
            public byte[] serialize(Document document) {
                return legacySerialize(document);
            }
        };
        Document small = document(32, 4);
        Document large = document(8192, 4);
        byte[] raw = serializer.serialize(large);
        assertTrue(raw.length > DocumentSerializer.DEFAULT_MIN_COMPRESS_SIZE);
        // serialize remains a raw-body API even when compression is enabled.
        assertArrayEquals(legacySerialize(large), raw);

        Entry<Key,Value> first = serializer.apply(new SimpleImmutableEntry<>(KEY, large));
        byte[] saved = first.getValue().get().clone();
        assertEquals(KEY, first.getKey());
        assertArrayEquals(legacy.apply(new SimpleImmutableEntry<>(KEY, large)).getValue().get(), saved);
        assertEquals(compress ? DocumentSerialization.GZIP : DocumentSerialization.NONE, saved[2]);

        Entry<Key,Value> second = serializer.apply(new SimpleImmutableEntry<>(KEY, small));
        assertEquals(DocumentSerialization.NONE, second.getValue().get()[2]);
        assertArrayEquals(legacy.apply(new SimpleImmutableEntry<>(KEY, small)).getValue().get(), second.getValue().get());
        assertArrayEquals(saved, first.getValue().get());
        Document restored = new KryoDocumentDeserializer().apply(first).getValue();
        assertArrayEquals(raw, legacySerialize(restored));
    }

    private static Document document(int valueSize, int fields) {
        Document document = new Document(KEY, true, false);
        String value = "AbCdEfGh01234567".repeat((valueSize + 15) / 16).substring(0, valueSize);
        for (int i = 0; i < fields; i++) {
            document.put("FIELD_" + i, new TypeAttribute<>(new LcNoDiacriticsType(value), KEY, true));
        }
        document.put(Document.DOCKEY_FIELD_NAME, new DocumentKey(KEY, true));
        return document;
    }

    private static void assertRoundTrip(byte[] expected, byte[] actual) {
        Document restored = new KryoDocumentDeserializer().deserialize(new ByteArrayInputStream(actual));
        assertArrayEquals(expected, legacySerialize(restored));
    }

    /** The stream-based writer used before output-buffer reuse. */
    private static byte[] legacySerialize(Document document) {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream(4096);
        try (Output output = new Output(bytes)) {
            document.write(new Kryo(), output);
        }
        return bytes.toByteArray();
    }
}
