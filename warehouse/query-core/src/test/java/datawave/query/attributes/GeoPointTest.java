package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.Collections;

import org.apache.accumulo.core.data.Key;
import org.junit.jupiter.api.Test;

import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;

import datawave.data.normalizer.GeoNormalizer;

class GeoPointTest {
    private static final Key KEY = new Key("row", "datatype\0uid", "field", "A&B", 123);

    @Test
    void preservesRawAndNormalizedValuesAcrossFormatsAndCopies() throws Exception {
        GeoNormalizer normalizer = new GeoNormalizer();
        for (String raw : new String[] {"0|0", "-90|-180", "90|180", "38.8977|-77.0365", "-0.00000001|179.99999999", "38:53:51.72N|77:2:11.4W",
                normalizer.normalize("38.8977|-77.0365")}) {
            GeoPoint point = new GeoPoint(raw, KEY, false);
            assertValue(point, raw);
            GeoPoint copy = point.copy();
            assertNotSame(point, copy);
            assertValue(copy, raw);
            assertEquals(point.sizeInBytes(), copy.sizeInBytes());

            GeoPoint target = new GeoPoint("1|2", KEY, true);
            try (Output output = new Output(512)) {
                point.write(null, output);
                try (Input input = new Input(output.toBytes())) {
                    target.read(null, input);
                }
            }
            assertValue(target, raw);
            assertEquals(point.sizeInBytes(), target.sizeInBytes());

            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            point.write(new DataOutputStream(bytes));
            target.readFields(new DataInputStream(new ByteArrayInputStream(bytes.toByteArray())));
            assertValue(target, raw);

            bytes.reset();
            try (ObjectOutputStream output = new ObjectOutputStream(bytes)) {
                output.writeObject(point);
            }
            try (ObjectInputStream input = new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray()))) {
                // Attribute is not Serializable, so Java serialization preserves the point but not superclass metadata.
                assertRawAndNormalizedValue((GeoPoint) input.readObject(), raw);
            }
        }
    }

    @Test
    void preservesComparisonAndRejectsMalformedValues() {
        assertEquals(0, new GeoPoint("1.0|2.0", KEY, true).compareTo(new GeoPoint("1|2", KEY, true)));
        assertThrows(IllegalArgumentException.class, () -> new GeoPoint("91|0", KEY, true));
        assertThrows(IllegalArgumentException.class, () -> new GeoPoint("0|181", KEY, true));
        assertThrows(IllegalArgumentException.class, () -> new GeoPoint("not a point", KEY, true));
    }

    private static void assertValue(GeoPoint point, String raw) {
        assertRawAndNormalizedValue(point, raw);
        assertEquals(KEY.getColumnVisibilityParsed(), point.getColumnVisibility());
        assertEquals(123, point.getTimestamp());
        assertEquals(false, point.isToKeep());
        assertEquals(0, point.compareTo(new GeoPoint(raw, KEY, false)));
    }

    private static void assertRawAndNormalizedValue(GeoPoint point, String raw) {
        assertEquals(raw, point.getGeoPoint());
        ValueTuple tuple = point.visit(Collections.singleton("GEO"), null).iterator().next();
        assertEquals(raw, tuple.getValue());
        assertEquals(new GeoNormalizer().normalize(raw), tuple.getNormalizedValue());
    }
}
