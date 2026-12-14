package datawave.ingest.mapreduce.job;

import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.SHARD;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.SHARD_FF;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.SHARD_INDEX;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.hex;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.population;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.rec;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.serialize;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.utf8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.TreeSet;
import java.util.stream.Stream;

import org.apache.accumulo.core.data.Key;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import datawave.ingest.mapreduce.job.BulkIngestKeyCodec.Layout;
import datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.Dict;
import datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.Rec;

/**
 * Every layout's {@code write}/{@code readFields} through {@link BulkIngestKey}: records round trip through a {@link DataInputBuffer} (the MEMCMP fast path)
 * and a plain {@link DataInputStream} (the generic path), each read consumes exactly its record, the table name {@link Text} is never aliased (plan 2.6), and
 * malformed input fails with an {@link IOException}. Also checks the serialized form against the layouts as the plan specifies them (2.2 - 2.4).
 */
public class BulkIngestKeyCodecRoundTripTest {

    private BulkIngestKeyCodec saved;

    @BeforeEach
    public void saveCodec() {
        saved = BulkIngestKeyCodec.current();
    }

    @AfterEach
    public void restoreCodec() {
        BulkIngestKeyCodec.installForTesting(saved);
    }

    static Stream<Arguments> codecs() {
        return BulkIngestKeyCodecOrderTest.codecs();
    }

    private static BulkIngestKeyCodec install(Layout layout, Dict dict) {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        BulkIngestKeyCodec.installForTesting(codec);
        return codec;
    }

    /** the records written back to back through {@link BulkIngestKey#write}; {@code end[i]} is where record i ends */
    private static final class Written {
        final byte[] data;
        final int[] end;

        Written(List<Rec> recs) {
            DataOutputBuffer out = new DataOutputBuffer();
            end = new int[recs.size()];
            try {
                for (int i = 0; i < recs.size(); i++) {
                    recs.get(i).bik.write(out);
                    end[i] = out.getLength();
                }
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            data = Arrays.copyOf(out.getData(), out.getLength());
        }

        int start(int i) {
            return i == 0 ? 0 : end[i - 1];
        }
    }

    private static void assertRoundTrip(String how, int i, Rec expected, BulkIngestKey actual) {
        Text table = actual.getTableName();
        Key key = actual.getKey();
        assertArrayEquals(expected.table, Arrays.copyOf(table.getBytes(), table.getLength()), () -> how + " record " + i + " table: " + expected);
        assertArrayEquals(expected.parts[0], key.getRowData().toArray(), () -> how + " record " + i + " row: " + expected);
        assertArrayEquals(expected.parts[1], key.getColumnFamilyData().toArray(), () -> how + " record " + i + " cf: " + expected);
        assertArrayEquals(expected.parts[2], key.getColumnQualifierData().toArray(), () -> how + " record " + i + " cq: " + expected);
        assertArrayEquals(expected.parts[3], key.getColumnVisibilityData().toArray(), () -> how + " record " + i + " cv: " + expected);
        assertEquals(expected.ts, key.getTimestamp(), () -> how + " record " + i + " timestamp: " + expected);
        assertEquals(expected.deleted, key.isDeleted(), () -> how + " record " + i + " deleted: " + expected);
        assertEquals(expected.bik.hashCode(), actual.hashCode(), () -> how + " record " + i + " hashCode: " + expected);
        assertEquals(expected.bik, actual, () -> how + " record " + i + " equals: " + expected);
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void roundTripThroughDataInputBuffer(Layout layout, Dict dict) throws IOException {
        install(layout, dict);
        List<Rec> recs = population().all();
        Written s = new Written(recs);

        // sequentially, into one reused key, as a Hadoop deserializer does
        DataInputBuffer in = new DataInputBuffer();
        in.reset(s.data, 0, s.data.length);
        BulkIngestKey reused = new BulkIngestKey();
        for (int i = 0; i < recs.size(); i++) {
            reused.readFields(in);
            int record = i;
            assertEquals(s.end[i], in.getPosition(), () -> "DataInputBuffer: record " + record + " consumed to " + in.getPosition() + ", record ends at "
                            + s.end[record] + ": " + recs.get(record));
            assertRoundTrip("DataInputBuffer, reused key", i, recs.get(i), reused);
        }

        // one record per buffer window, at its own offset, into a new key
        for (int i = 0; i < recs.size(); i++) {
            in.reset(s.data, s.start(i), s.end[i] - s.start(i));
            BulkIngestKey fresh = new BulkIngestKey();
            fresh.readFields(in);
            assertEquals(s.end[i], in.getPosition());
            assertRoundTrip("DataInputBuffer, new key", i, recs.get(i), fresh);
        }
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void roundTripThroughPlainDataInputStream(Layout layout, Dict dict) throws IOException {
        install(layout, dict);
        List<Rec> recs = population().all();
        Written s = new Written(recs);

        ByteArrayInputStream bytes = new ByteArrayInputStream(s.data);
        DataInputStream in = new DataInputStream(bytes);
        BulkIngestKey reused = new BulkIngestKey();
        for (int i = 0; i < recs.size(); i++) {
            reused.readFields(in);
            int record = i;
            assertEquals(s.data.length - s.end[i], bytes.available(),
                            () -> "DataInputStream: wrong number of bytes consumed by record " + record + ": " + recs.get(record));
            assertRoundTrip("DataInputStream", i, recs.get(i), reused);
        }
    }

    /** a DataInput that is neither a DataInputBuffer nor a DataInputStream, delivering one byte per read */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void roundTripThroughOtherDataInput(Layout layout, Dict dict) throws IOException {
        install(layout, dict);
        List<Rec> recs = population().handPicked;
        Written s = new Written(recs);
        ByteArrayInputStream bytes = new ByteArrayInputStream(s.data);
        DataInput in = new OneByteAtATime(bytes);
        BulkIngestKey reused = new BulkIngestKey();
        for (int i = 0; i < recs.size(); i++) {
            reused.readFields(in);
            assertEquals(s.data.length - s.end[i], bytes.available());
            assertRoundTrip("other DataInput", i, recs.get(i), reused);
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // aliasing (plan 2.6)
    // ------------------------------------------------------------------------------------------------------------------

    private static byte[] write(BulkIngestKey... keys) throws IOException {
        DataOutputBuffer out = new DataOutputBuffer();
        for (BulkIngestKey k : keys) {
            k.write(out);
        }
        return Arrays.copyOf(out.getData(), out.getLength());
    }

    private static BulkIngestKey read(byte[] data) throws IOException {
        DataInputBuffer in = new DataInputBuffer();
        in.reset(data, data.length);
        BulkIngestKey k = new BulkIngestKey();
        k.readFields(in);
        assertEquals(data.length, in.getPosition());
        return k;
    }

    private static void assertTable(byte[] expected, Text actual, String what) {
        assertArrayEquals(expected, Arrays.copyOf(actual.getBytes(), actual.getLength()), () -> what + ": expected " + hex(expected) + " got " + actual);
    }

    /**
     * Reading consecutive records of one table into one key keeps its Text; a record of another table assigns a new Text and leaves the old one's contents
     * alone (the reducer and combiner wrap {@code getTableName()} into new keys). LEGACY is exempt from the reuse (not the safety): plan 2.4 keeps it verbatim,
     * and verbatim allocates a Text per record.
     */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void readingRunsOfOneTableReusesTheTextAndNeverMutatesIt(Layout layout, Dict dict) throws IOException {
        install(layout, dict);
        byte[] other = utf8("edge");
        for (byte[] table : new byte[][] {SHARD_INDEX, SHARD, SHARD_FF, new byte[0]}) {
            Rec r1 = rec(table, "r1", "f", "q", "v", 1, false);
            Rec r2 = rec(table, "r2", "f", "q", "v", 2, false);
            Rec r3 = rec(other, "r3", "f", "q", "v", 3, false);
            Rec r4 = rec(table, "r4", "f", "q", "v", 4, false);
            byte[] data = write(r1.bik, r2.bik, r3.bik, r4.bik);
            DataInputBuffer in = new DataInputBuffer();
            in.reset(data, data.length);
            String label = layout + " " + dict + " table " + hex(table);

            BulkIngestKey k = new BulkIngestKey();
            k.readFields(in);
            Text t1 = k.getTableName();
            assertTable(table, t1, label + " r1");
            // the reducer pattern: a new key wrapping the deserialized key's table name
            BulkIngestKey wrapped = new BulkIngestKey(t1, new Key("w"));

            k.readFields(in);
            assertTable(table, k.getTableName(), label + " r2");
            if (layout != Layout.LEGACY) {
                assertSame(t1, k.getTableName(), label + ": a run of one table must keep the key's Text");
            }

            k.readFields(in);
            Text t3 = k.getTableName();
            assertNotSame(t1, t3, label + ": another table must get a new Text");
            assertTable(other, t3, label + " r3");
            assertTable(table, t1, label + ": the previous Text was mutated");
            assertTable(table, wrapped.getTableName(), label + ": a key wrapping the previous Text was changed");

            k.readFields(in);
            assertNotSame(t3, k.getTableName());
            assertTable(table, k.getTableName(), label + " r4");
            assertTable(other, t3, label + ": the previous Text was mutated");
            assertEquals(data.length, in.getPosition());
        }
    }

    /**
     * {@code setTableName} must change neither the dictionary nor any other key. A renamed key must still read the next record of its old table correctly.
     */
    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void setTableNameOnAReadKeyChangesNothingElse(Layout layout, Dict dict) throws IOException {
        BulkIngestKeyCodec codec = install(layout, dict);
        Text zzz = new Text("zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz");
        for (byte[] table : new byte[][] {SHARD_INDEX, SHARD, SHARD_FF}) {
            String label = layout + " " + dict + " table " + hex(table);
            Rec r1 = rec(table, "r1", "f", "q", "v", 1, false);
            Rec r2 = rec(table, "r2", "f", "q", "v", 2, false);
            Rec inline = rec(utf8("shardIndex\u0000"), "r", "f", "q", "v", 1, false);
            byte[] b1 = write(r1.bik);
            byte[] b2 = write(r2.bik);
            byte[] bInline = write(inline.bik);
            int id = codec.dictionary.idFor(new Text(table));

            BulkIngestKey a = read(b1);
            BulkIngestKey b = read(b2);
            b.setTableName(zzz);
            assertTable(table, a.getTableName(), label + ": setTableName on one read key changed another");
            a.setTableName(zzz);

            // the dictionary is unchanged: reads, writes, ids, raw comparisons
            assertTable(table, read(b1).getTableName(), label + ": setTableName changed later reads of the table");
            assertArrayEquals(b1, write(rec(table, "r1", "f", "q", "v", 1, false).bik), label + ": setTableName changed how the table is written");
            assertEquals(id, codec.dictionary.idFor(new Text(table)), label);
            if (id >= 0) {
                assertArrayEquals(table, codec.dictionary.nameBytes(id), label);
            }
            assertEquals(Integer.signum(r1.bik.compareTo(inline.bik)), Integer.signum(codec.compare(b1, 0, b1.length, bInline, 0, bInline.length)), label);
            assertEquals(Integer.signum(inline.bik.compareTo(r1.bik)), Integer.signum(codec.compare(bInline, 0, bInline.length, b1, 0, b1.length)), label);

            // a key whose Text was renamed reads its old table's next record correctly
            BulkIngestKey k = new BulkIngestKey();
            DataInputBuffer in = new DataInputBuffer();
            byte[] both = write(r1.bik, r2.bik);
            in.reset(both, both.length);
            k.readFields(in);
            BulkIngestKey wrapped = new BulkIngestKey(k.getTableName(), new Key("w"));
            k.setTableName(zzz);
            assertTable(table, wrapped.getTableName(), label + ": renaming a reused key changed an earlier key");
            k.readFields(in);
            assertTable(table, k.getTableName(), label + ": read after setTableName");
            assertEquals(r2.bik, k);
            assertEquals(r2.bik.hashCode(), k.hashCode());
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // malformed input
    // ------------------------------------------------------------------------------------------------------------------

    @ParameterizedTest
    @EnumSource(value = Layout.class, names = {"HEADER64", "MEMCMP"})
    public void tableIdOutsideTheReadersDictionaryFailsWithIOException(Layout layout) throws IOException {
        BulkIngestKeyCodec writer = BulkIngestKeyCodec.create(layout, BulkIngestTableDictionary.of(Arrays.asList("a", "b", "c", "d", "e")));
        List<BulkIngestKeyCodec> readers = Arrays.asList(BulkIngestKeyCodec.create(layout, BulkIngestTableDictionary.of(Arrays.asList("a", "b"))),
                        BulkIngestKeyCodec.create(layout, BulkIngestTableDictionary.EMPTY));
        for (String table : new String[] {"c", "e"}) {
            byte[] data = serialize(writer, rec(utf8(table), "r", "f", "q", "v", 1, false).bik);
            for (BulkIngestKeyCodec reader : readers) {
                BulkIngestKeyCodec.installForTesting(reader);
                DataInputBuffer buffer = new DataInputBuffer();
                buffer.reset(data, data.length);
                assertThrows(IOException.class, () -> new BulkIngestKey().readFields(buffer),
                                () -> layout + ": table " + table + " written as an id, read with " + reader + " (DataInputBuffer)");
                DataInputStream stream = new DataInputStream(new ByteArrayInputStream(data));
                assertThrows(IOException.class, () -> new BulkIngestKey().readFields(stream),
                                () -> layout + ": table " + table + " written as an id, read with " + reader + " (DataInputStream)");
            }
        }
    }

    /** every truncation of a record must fail with an IOException (EOFException included) on every read path, and never read past the truncation */
    @ParameterizedTest
    @EnumSource(Layout.class)
    public void truncatedRecordFailsWithIOException(Layout layout) {
        assertTimeoutPreemptively(Duration.ofSeconds(60), () -> {
            for (Dict dict : new Dict[] {Dict.ALL, Dict.EMPTY}) {
                install(layout, dict);
                List<Rec> recs = new ArrayList<>();
                List<Rec> hand = population().handPicked;
                for (int i = 0; i < hand.size(); i += 3) {
                    recs.add(hand.get(i));
                }
                recs.add(population().huge.get(0)); // a 65535 byte row
                recs.add(population().huge.get(4)); // a 65536 byte row
                recs.add(population().huge.get(12)); // a 65536 byte family
                recs.add(population().huge.get(28)); // a 65536 byte visibility
                for (Rec r : recs) {
                    byte[] full = write(r.bik);
                    // the record inside a larger array: a junk prefix, then the whole record and more, so a reader that ignores the limit would succeed
                    byte[] padded = new byte[full.length + 32];
                    Arrays.fill(padded, (byte) 0x01);
                    System.arraycopy(full, 0, padded, 5, full.length);
                    for (int n : truncations(full.length)) {
                        String label = layout + " " + dict + ": first " + n + " of " + full.length + " bytes of " + r;
                        DataInputBuffer exact = new DataInputBuffer();
                        exact.reset(Arrays.copyOf(full, n), n);
                        expectIOException(exact, label + " (DataInputBuffer, exact array)");
                        DataInputBuffer limited = new DataInputBuffer();
                        limited.reset(padded, 5, n);
                        expectIOException(limited, label + " (DataInputBuffer, limit inside a larger array)");
                        expectIOException(new DataInputStream(new ByteArrayInputStream(full, 0, n)), label + " (DataInputStream)");
                    }
                }
            }
        });
    }

    private static int[] truncations(int len) {
        if (len <= 700) {
            int[] all = new int[len];
            for (int i = 0; i < len; i++) {
                all[i] = i;
            }
            return all;
        }
        TreeSet<Integer> points = new TreeSet<>();
        for (int i = 0; i < 24; i++) {
            points.add(i);
            points.add(len - 1 - i);
        }
        for (int i = 65530; i < 65550; i++) {
            if (i < len) {
                points.add(i);
            }
        }
        points.add(len / 2);
        return points.stream().mapToInt(Integer::intValue).toArray();
    }

    private static void expectIOException(DataInput in, String label) {
        BulkIngestKey k = new BulkIngestKey();
        try {
            k.readFields(in);
        } catch (IOException expected) {
            return;
        } catch (RuntimeException e) {
            throw new AssertionError(label + ": expected an IOException, got " + e, e);
        }
        fail(label + ": read succeeded: " + k);
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the serialized form, as the plan specifies it
    // ------------------------------------------------------------------------------------------------------------------

    /** the ids the plan assigns: distinct names in unsigned byte order, at most {@link BulkIngestTableDictionary#MAX_IDS} */
    private static int specId(List<String> names, byte[] table) {
        TreeSet<byte[]> sorted = new TreeSet<>(Arrays::compareUnsigned);
        for (String n : names) {
            sorted.add(utf8(n));
        }
        int id = 0;
        for (byte[] n : sorted) {
            if (id >= BulkIngestTableDictionary.MAX_IDS) {
                break;
            }
            if (Arrays.equals(n, table)) {
                return id;
            }
            id++;
        }
        return -1;
    }

    /** plan 2.2 */
    private static byte[] specHeader64(int id, Rec r) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        int rl = r.parts[0].length;
        int fl = r.parts[1].length;
        int ql = r.parts[2].length;
        boolean inline = id < 0;
        boolean ext = rl >= 65536 || fl >= 65536 || ql >= 65536;
        long h = (ext ? 1L << 63 : 0) | (inline ? 1L << 62 : 0) | (inline ? 0 : (long) id << 48);
        if (!ext) {
            h |= ((long) rl << 32) | ((long) fl << 16) | ql;
        }
        out.writeLong(h);
        if (inline) {
            WritableUtils.writeVInt(out, r.table.length);
            out.write(r.table);
        }
        if (ext) {
            out.writeInt(rl);
            out.writeInt(fl);
            out.writeInt(ql);
        }
        out.write(r.parts[0]);
        out.write(r.parts[1]);
        out.write(r.parts[2]);
        WritableUtils.writeVInt(out, r.parts[3].length);
        out.write(r.parts[3]);
        out.writeLong(r.ts ^ Long.MAX_VALUE);
        out.writeByte(r.deleted ? 0 : 1);
        out.flush();
        return bytes.toByteArray();
    }

    /** plan 2.3 */
    private static byte[] specMemcmp(int id, Rec r) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeShort(id < 0 ? 0xFFFF : id);
        if (id < 0) {
            escaped(out, r.table);
        }
        for (byte[] part : r.parts) {
            escaped(out, part);
        }
        out.writeLong(r.ts ^ Long.MAX_VALUE);
        out.writeByte(r.deleted ? 0 : 1);
        out.flush();
        return bytes.toByteArray();
    }

    private static void escaped(DataOutputStream out, byte[] b) throws IOException {
        for (byte x : b) {
            out.writeByte(x);
            if (x == 0) {
                out.writeByte(0xFF);
            }
        }
        out.writeByte(0x00);
        out.writeByte(0x01);
    }

    /** plan 2.4: today's format */
    private static byte[] specLegacy(Rec r) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        WritableUtils.writeVInt(out, r.table.length);
        out.write(r.table);
        for (byte[] part : r.parts) {
            WritableUtils.writeVInt(out, part.length);
            out.write(part);
        }
        WritableUtils.writeVLong(out, r.ts);
        out.writeBoolean(r.deleted);
        out.flush();
        return bytes.toByteArray();
    }

    @ParameterizedTest(name = "{0} {1}")
    @MethodSource("codecs")
    public void serializedFormMatchesThePlan(Layout layout, Dict dict) throws IOException {
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.create(layout, dict.dictionary());
        List<String> names = dict.names();
        List<Rec> recs = new ArrayList<>(population().handPicked);
        recs.addAll(population().huge);
        for (Rec r : recs) {
            int id = specId(names, r.table);
            byte[] expected;
            switch (layout) {
                case HEADER64:
                    expected = specHeader64(id, r);
                    break;
                case MEMCMP:
                    expected = specMemcmp(id, r);
                    break;
                default:
                    expected = specLegacy(r);
            }
            byte[] actual = serialize(codec, r.bik);
            if (!Arrays.equals(expected, actual)) {
                int at = Arrays.mismatch(expected, actual);
                fail(codec + ": serialized form differs from the plan at byte " + at + " for " + r + " (spec id " + id + ")\n  expected " + hex(expected)
                                + "\n  actual   " + hex(actual));
            }
        }
    }

    /** a DataInput over a stream that is not a DataInputStream; readFully loops readByte */
    private static final class OneByteAtATime implements DataInput {
        private final ByteArrayInputStream in;

        OneByteAtATime(ByteArrayInputStream in) {
            this.in = in;
        }

        @Override
        public byte readByte() throws IOException {
            int b = in.read();
            if (b < 0) {
                throw new java.io.EOFException();
            }
            return (byte) b;
        }

        @Override
        public void readFully(byte[] b) throws IOException {
            readFully(b, 0, b.length);
        }

        @Override
        public void readFully(byte[] b, int off, int len) throws IOException {
            for (int i = 0; i < len; i++) {
                b[off + i] = readByte();
            }
        }

        @Override
        public int skipBytes(int n) throws IOException {
            int i = 0;
            while (i < n && in.read() >= 0) {
                i++;
            }
            return i;
        }

        @Override
        public boolean readBoolean() throws IOException {
            return readByte() != 0;
        }

        @Override
        public int readUnsignedByte() throws IOException {
            return readByte() & 0xFF;
        }

        @Override
        public short readShort() throws IOException {
            return (short) ((readUnsignedByte() << 8) | readUnsignedByte());
        }

        @Override
        public int readUnsignedShort() throws IOException {
            return readShort() & 0xFFFF;
        }

        @Override
        public char readChar() throws IOException {
            return (char) readShort();
        }

        @Override
        public int readInt() throws IOException {
            return (readUnsignedShort() << 16) | readUnsignedShort();
        }

        @Override
        public long readLong() throws IOException {
            return ((long) readInt() << 32) | (readInt() & 0xFFFFFFFFL);
        }

        @Override
        public float readFloat() throws IOException {
            return Float.intBitsToFloat(readInt());
        }

        @Override
        public double readDouble() throws IOException {
            return Double.longBitsToDouble(readLong());
        }

        @Override
        public String readLine() {
            throw new UnsupportedOperationException();
        }

        @Override
        public String readUTF() {
            throw new UnsupportedOperationException();
        }
    }
}
