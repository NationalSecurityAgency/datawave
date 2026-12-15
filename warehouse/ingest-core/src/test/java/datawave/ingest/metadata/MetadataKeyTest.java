package datawave.ingest.metadata;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import org.junit.jupiter.api.Test;

public class MetadataKeyTest {

    @Test
    public void testHashIsTheHashOfTheConcatenation() {
        assertConcatenatedHash("", "", "");
        assertConcatenatedHash("FIELD_1", "csv", "20140402");
        assertConcatenatedHash("csv", "", "datawave.data.type.LcNoDiacriticsType");
        assertConcatenatedHash("\u00dcn\u00efc\u00f6d\u00e9", "\u4e2d\u6587", "null");
    }

    @Test
    public void testHashOfPartsLongerThanThePowerTable() {
        String longPart = "X".repeat(200);
        assertConcatenatedHash(longPart, longPart, longPart);
        assertConcatenatedHash("a", "b".repeat(63), "c".repeat(64));
        assertConcatenatedHash("a", "b".repeat(65), "c".repeat(1000));
    }

    @Test
    public void testEqualOnlyWhenEveryPartIsEqual() {
        MetadataKey key = new MetadataKey().set("ab", "c", "d");
        assertEquals(key, new MetadataKey().set("ab", "c", "d"));
        assertEquals(key, key.copy());
        assertEquals(key.hashCode(), key.copy().hashCode());

        // the same concatenation, so the same hash, but different parts
        MetadataKey shifted = new MetadataKey().set("a", "bc", "d");
        assertEquals(key.hashCode(), shifted.hashCode());
        assertNotEquals(key, shifted);
        assertNotEquals(key, new MetadataKey().set("ab", "c", "e"));
    }

    @Test
    public void testCopyIsUnaffectedByReusingTheOriginal() {
        MetadataKey probe = new MetadataKey().set("ab", "c", "d");
        MetadataKey copy = probe.copy();
        probe.set("x", "y", "z");
        assertEquals(new MetadataKey().set("ab", "c", "d"), copy);
        assertNotEquals(probe, copy);
    }

    private static void assertConcatenatedHash(String first, String second, String third) {
        assertEquals((first + second + third).hashCode(), new MetadataKey().set(first, second, third).hashCode());
    }
}
