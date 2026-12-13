package datawave.ingest.mapreduce.job;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.PartialKey;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.ingest.mapreduce.job.BulkIngestKeyCodec.Layout;

/**
 * The MEMCMP codec's eight-bytes-at-a-time (SWAR) pieces, against byte-by-byte references: the 0x00 test {@code zeroLanes}, the escape {@code escapeInto}, the
 * one-pass unescape {@code unescapeInto}, and the per-thread scratch array. Record-level behavior (serialized form, round trips, truncation, order) is covered
 * by the {@code BulkIngestKeyCodec*Test}s.
 */
public class BulkIngestKeyMemcmpSwarTest {

    /** the bytes the zero test and the escape treat specially: 0x00, its neighbours, and both sides of the top bit */
    private static final byte[] EDGE_BYTES = {0x00, 0x01, 0x7F, (byte) 0x80, (byte) 0x81, (byte) 0xFE, (byte) 0xFF};

    private BulkIngestKeyCodec saved;

    @BeforeEach
    public void saveCodec() {
        saved = BulkIngestKeyCodec.current();
    }

    @AfterEach
    public void restoreCodec() {
        BulkIngestKeyCodec.installForTesting(saved);
    }

    // ------------------------------------------------------------------------------------------------------------------
    // references
    // ------------------------------------------------------------------------------------------------------------------

    /** the index of the first 0x00 among the 8 little-endian bytes of {@code v}, or -1 */
    private static int firstZeroLane(long v) {
        for (int lane = 0; lane < 8; lane++) {
            if (((v >>> (8 * lane)) & 0xFF) == 0) {
                return lane;
            }
        }
        return -1;
    }

    /** esc(a) 00 01, one byte at a time */
    private static byte[] escapeReference(byte[] a) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte x : a) {
            out.write(x);
            if (x == 0) {
                out.write(0xFF);
            }
        }
        out.write(0x00);
        out.write(0x01);
        return out.toByteArray();
    }

    /** lengths around every multiple of 8 up to 72, so each word/tail split is hit, and a few long ones */
    private static List<byte[]> components(Random rand) {
        List<byte[]> l = new ArrayList<>();
        for (int len = 0; len <= 72; len++) {
            for (int i = 0; i < 40; i++) {
                l.add(randomBytes(rand, len, i % 4));
            }
        }
        // runs of 0x00, and 0x00 at the very start and end of a word
        l.add(new byte[16]);
        l.add(new byte[] {0, 'a', 'b', 'c', 'd', 'e', 'f', 'g', 0});
        l.add(new byte[] {'a', 'b', 'c', 'd', 'e', 'f', 'g', 0, 0, 1, 0, (byte) 0xFF});
        for (int len : new int[] {511, 512, 513, 4096, 70_000}) {
            l.add(randomBytes(rand, len, 1));
        }
        return l;
    }

    /** {@code density} 0: no 0x00; 1: edge bytes only; 2: mostly text, some edge bytes; 3: mostly 0x00 */
    private static byte[] randomBytes(Random rand, int len, int density) {
        byte[] b = new byte[len];
        for (int i = 0; i < len; i++) {
            switch (density) {
                case 0:
                    b[i] = (byte) (1 + rand.nextInt(255));
                    break;
                case 1:
                    b[i] = EDGE_BYTES[rand.nextInt(EDGE_BYTES.length)];
                    break;
                case 2:
                    b[i] = rand.nextInt(6) == 0 ? EDGE_BYTES[rand.nextInt(EDGE_BYTES.length)] : (byte) ('a' + rand.nextInt(26));
                    break;
                default:
                    b[i] = rand.nextInt(4) == 0 ? (byte) (1 + rand.nextInt(255)) : 0;
            }
        }
        return b;
    }

    // ------------------------------------------------------------------------------------------------------------------
    // zeroLanes
    // ------------------------------------------------------------------------------------------------------------------

    /** every word whose bytes are all edge bytes (7^8, about 5.7 million), including every borrow pattern a 0x00 can cause above it */
    @Test
    public void zeroLanesFindsTheFirstZeroOfEveryEdgeByteWord() {
        int words = 1;
        for (int i = 0; i < 8; i++) {
            words *= EDGE_BYTES.length;
        }
        for (int w = 0; w < words; w++) {
            long v = 0;
            int digits = w;
            for (int lane = 0; lane < 8; lane++) {
                v |= (EDGE_BYTES[digits % EDGE_BYTES.length] & 0xFFL) << (8 * lane);
                digits /= EDGE_BYTES.length;
            }
            assertZeroLanes(v);
        }
    }

    @Test
    public void zeroLanesFindsTheFirstZeroOfRandomWords() {
        Random rand = new Random(17);
        for (int i = 0; i < 2_000_000; i++) {
            long v = rand.nextLong();
            // force a 0x00 into a random lane half the time, else random words almost never hold one
            if (rand.nextBoolean()) {
                v &= ~(0xFFL << (8 * rand.nextInt(8)));
            }
            assertZeroLanes(v);
        }
    }

    private static void assertZeroLanes(long v) {
        long t = BulkIngestKeyMemcmpCodec.zeroLanes(v);
        int want = firstZeroLane(v);
        if (want < 0) {
            assertEquals(0, t, () -> String.format("no 0x00 in %016X, but zeroLanes is %016X", v, t));
        } else {
            assertTrue(t != 0, () -> String.format("0x00 in lane %d of %016X, but zeroLanes is 0", want, v));
            assertEquals(want, Long.numberOfTrailingZeros(t) >>> 3, () -> String.format("first 0x00 of %016X; zeroLanes %016X", v, t));
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // escapeInto
    // ------------------------------------------------------------------------------------------------------------------

    /** at any source and output offset, into an array with exactly the documented room (2 * len + 2), so a write past it fails */
    @Test
    public void escapeIntoMatchesTheByteByByteEscape() {
        Random rand = new Random(23);
        for (byte[] c : components(rand)) {
            byte[] want = escapeReference(c);
            for (int srcOff : new int[] {0, 1, 7}) {
                byte[] src = new byte[srcOff + c.length + 3];
                Arrays.fill(src, (byte) 0x55);
                System.arraycopy(c, 0, src, srcOff, c.length);
                for (int p : new int[] {0, 3}) {
                    byte[] s = new byte[p + 2 * c.length + 2];
                    int end = BulkIngestKeyMemcmpCodec.escapeInto(s, p, src, srcOff, c.length);
                    assertEquals(p + want.length, end, () -> "end position for " + hex(c));
                    assertArrayEquals(want, Arrays.copyOfRange(s, p, end), () -> "escape of " + hex(c));
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // unescapeInto
    // ------------------------------------------------------------------------------------------------------------------

    /**
     * Each escaped component inside a buffer, after a junk prefix: once followed by another component (so words run past the terminator), once ending the
     * buffer exactly at the terminator (so the last bytes take the one-at-a-time path), and starting from a one-byte scratch array so it must grow.
     */
    @Test
    public void unescapeIntoInvertsTheEscape() throws IOException {
        Random rand = new Random(29);
        for (byte[] c : components(rand)) {
            byte[] esc = escapeReference(c);
            for (int prefix : new int[] {0, 5}) {
                byte[] followed = concat(new byte[prefix], esc, new byte[] {'n', 'e', 'x', 't', 0, 1});
                checkUnescape(c, followed, prefix, followed.length, prefix + esc.length, 512);
                byte[] exact = concat(new byte[prefix], esc);
                checkUnescape(c, exact, prefix, exact.length, prefix + esc.length, 1);
            }
        }
    }

    private static void checkUnescape(byte[] want, byte[] b, int p, int end, int wantNext, int scratchSize) throws IOException {
        BulkIngestKeyMemcmpCodec.Scratch scratch = new BulkIngestKeyMemcmpCodec.Scratch();
        scratch.buf = new byte[scratchSize];
        long r = BulkIngestKeyMemcmpCodec.unescapeInto(b, p, end, scratch);
        int n = (int) (r >>> 32);
        assertEquals(want.length, n, () -> "unescaped length of " + hex(want));
        assertArrayEquals(want, Arrays.copyOf(scratch.buf, n), () -> "unescape of " + hex(want));
        assertEquals(wantNext, (int) r, () -> "position after the terminator of " + hex(want));
    }

    /**
     * Every limit before the terminator ends fails with EOFException, although the bytes past the limit would complete the component: nothing past the limit is
     * used. (Whether bytes past the limit are read is not observable here; the eight-byte path's guard keeps them unread.)
     */
    @Test
    public void unescapeIntoNeverUsesBytesPastTheLimit() {
        Random rand = new Random(31);
        for (byte[] c : components(rand)) {
            if (c.length > 600) {
                continue;
            }
            byte[] esc = escapeReference(c);
            // past the component: a terminator, so a reader that ignored the limit would succeed
            byte[] b = concat(esc, new byte[] {0, 1, 0, 1, 0, 1, 0, 1, 0, 1});
            for (int end = 0; end < esc.length; end++) {
                int limit = end;
                assertThrows(EOFException.class, () -> BulkIngestKeyMemcmpCodec.unescapeInto(b, 0, limit, new BulkIngestKeyMemcmpCodec.Scratch()),
                                () -> "limit " + limit + " of " + esc.length + " for " + hex(c));
            }
        }
    }

    /** 0x00 followed by anything but 0xFF or 0x01, both early in a buffer (eight-byte path) and in its last bytes (one-at-a-time path) */
    @Test
    public void unescapeIntoRejectsAMalformedEscape() {
        for (int next = 0; next < 256; next++) {
            if (next == 0x01 || next == 0xFF) {
                continue;
            }
            byte[] early = {'a', 'b', 0, (byte) next, 'c', 'd', 'e', 'f', 'g', 'h', 'i', 'j', 0, 1};
            byte[] late = {'a', 'b', 0, (byte) next, 0, 1};
            for (byte[] b : new byte[][] {early, late}) {
                IOException e = assertThrows(IOException.class,
                                () -> BulkIngestKeyMemcmpCodec.unescapeInto(b, 0, b.length, new BulkIngestKeyMemcmpCodec.Scratch()));
                assertTrue(e.getMessage().startsWith("Malformed"), e::getMessage);
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the scratch array, through BulkIngestKey
    // ------------------------------------------------------------------------------------------------------------------

    private static BulkIngestKey key(Random rand, int density) {
        Key k = new Key(randomBytes(rand, rand.nextInt(30), density), randomBytes(rand, rand.nextInt(30), density),
                        randomBytes(rand, rand.nextInt(60), density), randomBytes(rand, rand.nextInt(12), density), rand.nextLong(), rand.nextBoolean(), false);
        return new BulkIngestKey(new Text("table" + rand.nextInt(3)), k);
    }

    private static void assertSameKey(BulkIngestKey want, BulkIngestKey got) {
        assertEquals(want.getTableName(), got.getTableName());
        assertTrue(want.getKey().equals(got.getKey(), PartialKey.ROW_COLFAM_COLQUAL_COLVIS_TIME_DEL), () -> want + " read back as " + got);
    }

    /** a record and a component larger than the retained size round trip, and the thread keeps at most RETAIN_MAX afterwards */
    @Test
    public void largeRecordsRoundTripWithoutKeepingALargeScratch() throws IOException {
        BulkIngestKeyCodec.installForTesting(BulkIngestKeyCodec.create(Layout.MEMCMP, BulkIngestTableDictionary.EMPTY));
        Random rand = new Random(37);
        byte[] big = randomBytes(rand, BulkIngestKeyMemcmpCodec.Scratch.RETAIN_MAX + 1000, 1);
        BulkIngestKey written = new BulkIngestKey(new Text("t"), new Key(big, new byte[] {0}, big, new byte[0], 5L, false, false));
        DataOutputBuffer out = new DataOutputBuffer();
        written.write(out);
        assertTrue(BulkIngestKeyMemcmpCodec.Scratch.get().buf.length <= BulkIngestKeyMemcmpCodec.Scratch.RETAIN_MAX, "write kept a large scratch array");

        DataInputBuffer in = new DataInputBuffer();
        in.reset(out.getData(), out.getLength());
        BulkIngestKey read = new BulkIngestKey();
        read.readFields(in);
        assertSameKey(written, read);
        assertEquals(out.getLength(), in.getPosition());
        assertTrue(BulkIngestKeyMemcmpCodec.Scratch.get().buf.length <= BulkIngestKeyMemcmpCodec.Scratch.RETAIN_MAX, "read kept a large scratch array");
    }

    /** the codec is process-wide: threads writing and reading at the same time must not share a scratch array */
    @Test
    public void concurrentThreadsDoNotShareScratch() throws Exception {
        BulkIngestKeyCodec.installForTesting(BulkIngestKeyCodec.create(Layout.MEMCMP, BulkIngestTableDictionary.EMPTY));
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            List<Future<?>> done = new ArrayList<>();
            for (int t = 0; t < 4; t++) {
                int seed = t;
                done.add(pool.submit(() -> {
                    Random rand = new Random(seed);
                    DataOutputBuffer out = new DataOutputBuffer();
                    DataInputBuffer in = new DataInputBuffer();
                    BulkIngestKey read = new BulkIngestKey();
                    for (int i = 0; i < 20_000; i++) {
                        BulkIngestKey k = key(rand, i % 4);
                        out.reset();
                        k.write(out);
                        in.reset(out.getData(), out.getLength());
                        read.readFields(in);
                        assertSameKey(k, read);
                    }
                    return null;
                }));
            }
            for (Future<?> f : done) {
                f.get();
            }
        } finally {
            pool.shutdownNow();
        }
    }

    // ------------------------------------------------------------------------------------------------------------------

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (byte[] p : parts) {
            out.write(p, 0, p.length);
        }
        return out.toByteArray();
    }

    private static String hex(byte[] b) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < Math.min(b.length, 40); i++) {
            sb.append(String.format("%02X ", b[i] & 0xFF));
        }
        return b.length > 40 ? sb + "... (" + b.length + " bytes)" : sb.toString().trim();
    }
}
