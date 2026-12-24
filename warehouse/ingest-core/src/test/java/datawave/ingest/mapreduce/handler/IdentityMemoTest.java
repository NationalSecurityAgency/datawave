package datawave.ingest.mapreduce.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

public class IdentityMemoTest {

    private final List<String> computed = new ArrayList<>();

    private final IdentityMemo<String,String> memo = new IdentityMemo<>(key -> {
        computed.add(key);
        if ("bad".equals(key)) {
            throw new IllegalArgumentException(key);
        }
        return key == null ? null : "value-" + key;
    });

    @Test
    public void testSameReferenceIsComputedOnce() {
        String first = memo.get("a");
        assertEquals("value-a", first);
        assertSame(first, memo.get("a"));
        assertEquals(List.of("a"), computed);
    }

    @Test
    public void testEqualButDistinctKeyIsRecomputed() {
        String key = new String("a");
        String equalKey = new String("a");
        assertNotSame(key, equalKey);

        assertEquals("value-a", memo.get(key));
        assertEquals("value-a", memo.get(equalKey));
        assertEquals(List.of("a", "a"), computed);
    }

    @Test
    public void testOnlyMostRecentKeyIsRemembered() {
        assertEquals("value-a", memo.get("a"));
        assertEquals("value-b", memo.get("b"));
        assertEquals("value-a", memo.get("a"));
        assertEquals(List.of("a", "b", "a"), computed);
    }

    @Test
    public void testNullKeyIsNeverRemembered() {
        assertNull(memo.get(null));
        assertNull(memo.get(null));
        assertEquals(2, computed.size());

        // and does not displace the remembered key
        memo.get("a");
        assertNull(memo.get(null));
        assertEquals("value-a", memo.get("a"));
        assertEquals(4, computed.size());
    }

    @Test
    public void testNullValueIsRemembered() {
        int[] calls = new int[1];
        IdentityMemo<String,String> nullMemo = new IdentityMemo<>(key -> {
            calls[0]++;
            return null;
        });
        assertNull(nullMemo.get("a"));
        assertNull(nullMemo.get("a"));
        assertEquals(1, calls[0]);
    }

    @Test
    public void testExceptionDoesNotLeaveStaleValue() {
        assertEquals("value-a", memo.get("a"));
        assertThrows(IllegalArgumentException.class, () -> memo.get("bad"));
        // the failed key was not remembered
        assertThrows(IllegalArgumentException.class, () -> memo.get("bad"));
        // the previous key still was
        assertEquals("value-a", memo.get("a"));
        assertEquals(List.of("a", "bad", "bad"), computed);
    }
}
