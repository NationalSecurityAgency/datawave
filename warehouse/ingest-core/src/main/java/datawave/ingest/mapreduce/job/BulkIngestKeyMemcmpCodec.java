package datawave.ingest.mapreduce.job;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.EOFException;
import java.io.IOException;
import java.util.Arrays;

import org.apache.accumulo.core.data.ByteSequence;
import org.apache.accumulo.core.data.Key;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;

/**
 * The byte-comparable layout, selected with {@code memcmp}: an unsigned byte comparison of two records is the key comparison.
 *
 * <pre>
 * uint16 tableId                  0xFFFF = INLINE: esc(name) 00 01 follows
 * esc(row) 00 01  esc(cf) 00 01  esc(cq) 00 01  esc(cv) 00 01
 * int64(ts ^ Long.MAX_VALUE)      as unsigned big-endian bytes: descending timestamp
 * byte(deleted ? 0 : 1)           deleted first
 * </pre>
 *
 * {@code esc} writes each 0x00 as 0x00 0xFF, and 0x00 0x01 ends the component, so an escaped component is prefix-free and sorts as the raw bytes do; the
 * concatenation sorts as the tuple. The one exception is a known table against an inline one (0xFFFF would put every inline table last): that pair compares the
 * known table's escaped name against the inline name, so tables still sort by name.
 * <p>
 * The record is prefix-free, so two different records differ inside the shorter one. The comparator compares {@code min(l1, l2)} bytes, which gives the same
 * answer when one of the two lengths runs past its record. It does not find record ends, so two equal records passed lengths that both run past them compare
 * whatever follows; MapReduce always passes exact key lengths.
 * <p>
 * Escaping is what this layout pays for its one-call comparator, so both directions keep it cheap. {@link #write} builds the whole record in a per-thread
 * {@link Scratch} array, escaping eight bytes at a time ({@link #escapeInto}), and hands it to the output in one call. {@link #read} parses the record in place
 * from a {@link DataInputBuffer}'s array (what every MapReduce deserialization path passes), unescaping each component in one eight-bytes-at-a-time pass
 * ({@link #unescapeInto}), and falls back to a byte-at-a-time reader for any other {@link DataInput}. {@link #zeroLanes} explains the eight-byte 0x00 test that
 * both rely on.
 */
final class BulkIngestKeyMemcmpCodec extends BulkIngestKeyCodec {

    static final int INLINE_ID = 0xFFFF;
    /** the timestamp and deleted flag */
    static final int TRAILER = 9;

    BulkIngestKeyMemcmpCodec(BulkIngestTableDictionary dictionary) {
        super(Layout.MEMCMP, dictionary);
        if (dictionary.size() >= INLINE_ID) {
            throw new IllegalArgumentException("dictionary of " + dictionary.size() + " ids does not fit the 16 bit id");
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // write
    // ------------------------------------------------------------------------------------------------------------------

    /**
     * Builds the whole record in this thread's {@link Scratch} array, then hands it to {@code out} in one {@code write}.
     * <p>
     * One call per record matters more than anything else here: on the map side {@code out} is MapOutputBuffer's {@code DataOutputStream}, where every call,
     * even a one-byte {@code writeByte}, runs the buffer's bookkeeping. Writing field by field took about 20 calls per record and roughly half of the write
     * time.
     */
    @Override
    void write(BulkIngestKey bik, DataOutput out) throws IOException {
        Key key = bik.key;
        Text table = bik.tableName;
        ByteSequence row = key.getRowData();
        ByteSequence cf = key.getColumnFamilyData();
        ByteSequence cq = key.getColumnQualifierData();
        ByteSequence cv = key.getColumnVisibilityData();
        int id = dictionary.idFor(table);
        int nameLen = id < 0 ? table.getLength() : 0;

        // The most the record can take, so the escape loops never check for room: every byte a 0x00 (each written as two bytes), plus the
        // 2-byte id, a 2-byte terminator for the name and for each of the four components, and the trailer. Computed as a long so huge
        // components cannot overflow it.
        long max = 2L + 2L * ((long) nameLen + row.length() + cf.length() + cq.length() + cv.length()) + 2L * 5 + TRAILER;
        byte[] s = Scratch.get().forRecord(max);

        int p;
        if (id < 0) {
            noteInline(table);
            s[0] = (byte) (INLINE_ID >>> 8);
            s[1] = (byte) INLINE_ID;
            p = escapeInto(s, 2, table.getBytes(), 0, nameLen);
        } else {
            // big-endian, as DataOutput.writeShort writes it
            s[0] = (byte) (id >>> 8);
            s[1] = (byte) id;
            p = 2;
        }
        p = escapeInto(s, p, row);
        p = escapeInto(s, p, cf);
        p = escapeInto(s, p, cq);
        p = escapeInto(s, p, cv);
        // the trailer, as writeLong (big-endian) and writeByte would write it
        LONG_BE.set(s, p, encodeTimestamp(key.getTimestamp()));
        s[p + 8] = (byte) encodeDeleted(key.isDeleted());
        out.write(s, 0, p + TRAILER);
    }

    private static int escapeInto(byte[] s, int p, ByteSequence bs) {
        if (bs.isBackedByArray()) {
            return escapeInto(s, p, bs.getBackingArray(), bs.offset(), bs.length());
        }
        byte[] a = bs.toArray();
        return escapeInto(s, p, a, 0, a.length);
    }

    /**
     * Writes {@code a[off, off + len)} into {@code s} at {@code p} with every 0x00 as 0x00 0xFF, then the 0x00 0x01 terminator.
     * <p>
     * Eight bytes at a time (SWAR, see {@link #zeroLanes}): a word with no 0x00 in it, the common case, is copied with one 8-byte load and one 8-byte store. A
     * word that holds a 0x00 is copied byte by byte, adding the 0xFF after each 0x00. The last {@code len % 8} bytes are copied byte by byte too.
     *
     * @param s
     *            the output; must have room for {@code 2 * len + 2} bytes from {@code p}, the size when every byte is a 0x00
     * @return the position in {@code s} just past the terminator
     */
    static int escapeInto(byte[] s, int p, byte[] a, int off, int len) {
        int i = off;
        int end = off + len;
        for (; i + 8 <= end; i += 8) {
            // little-endian, so the byte at a[i] is the lowest lane, as zeroLanes expects; the store writes the bytes back in the same order
            long v = (long) LONG_LE.get(a, i);
            if (zeroLanes(v) == 0) {
                LONG_LE.set(s, p, v);
                p += 8;
            } else {
                p = escapeBytes(s, p, a, i, i + 8);
            }
        }
        p = escapeBytes(s, p, a, i, end);
        s[p] = 0x00;
        s[p + 1] = 0x01;
        return p + 2;
    }

    /** {@link #escapeInto}'s slow path: {@code a[from, to)} one byte at a time, each 0x00 followed by 0xFF */
    private static int escapeBytes(byte[] s, int p, byte[] a, int from, int to) {
        for (int i = from; i < to; i++) {
            byte x = a[i];
            s[p++] = x;
            if (x == 0) {
                s[p++] = (byte) 0xFF;
            }
        }
        return p;
    }

    // ------------------------------------------------------------------------------------------------------------------
    // read
    // ------------------------------------------------------------------------------------------------------------------

    @Override
    void read(BulkIngestKey bik, DataInput in) throws IOException {
        if (in instanceof DataInputBuffer) {
            readBuffer(bik, (DataInputBuffer) in);
        } else {
            readStream(bik, in);
        }
    }

    /**
     * Parses the record in place from the buffer's array, then moves the buffer past it with one {@code skipBytes}. Each component is unescaped into this
     * thread's {@link Scratch} array by {@link #unescapeInto} and copied out at its exact length. No byte at or past {@code in.getLength()} is read.
     */
    private void readBuffer(BulkIngestKey bik, DataInputBuffer in) throws IOException {
        byte[] b = in.getData();
        int start = in.getPosition();
        int end = in.getLength();
        if (end - start < 2) {
            throw new EOFException("Truncated BulkIngestKey record");
        }
        Scratch scratch = Scratch.get();
        try {
            int id = ((b[start] & 0xFF) << 8) | (b[start + 1] & 0xFF);
            int p = start + 2;
            if (id == INLINE_ID) {
                long r = unescapeInto(b, p, end, scratch);
                // setTableName copies, so the name does not keep the scratch array
                setTableName(bik, scratch.buf, 0, unescapedLength(r));
                p = nextPosition(r);
            } else {
                byte[] name = knownName(id);
                setTableName(bik, name, 0, name.length);
            }

            // unescapeInto may replace scratch.buf with a larger array, so read the field after each call
            long r = unescapeInto(b, p, end, scratch);
            byte[] row = Arrays.copyOf(scratch.buf, unescapedLength(r));
            r = unescapeInto(b, nextPosition(r), end, scratch);
            byte[] cf = Arrays.copyOf(scratch.buf, unescapedLength(r));
            r = unescapeInto(b, nextPosition(r), end, scratch);
            byte[] cq = Arrays.copyOf(scratch.buf, unescapedLength(r));
            r = unescapeInto(b, nextPosition(r), end, scratch);
            byte[] cv = Arrays.copyOf(scratch.buf, unescapedLength(r));
            p = nextPosition(r);

            if (end - p < TRAILER) {
                throw new EOFException("Truncated BulkIngestKey record");
            }
            long ts = decodeTimestamp((long) LONG_BE.get(b, p));
            boolean deleted = decodeDeleted(b[p + 8]);
            p += TRAILER;

            int consumed = p - start;
            if (in.skipBytes(consumed) != consumed) {
                throw new EOFException("Truncated BulkIngestKey record");
            }
            bik.key = new Key(row, cf, cq, cv, ts, deleted, false);
        } finally {
            // a huge component may have grown the scratch array; do not keep that much memory per thread
            scratch.release();
        }
    }

    /** Reads byte by byte, for a {@link DataInput} that does not expose its bytes. */
    private void readStream(BulkIngestKey bik, DataInput in) throws IOException {
        int id = in.readUnsignedShort();
        if (id == INLINE_ID) {
            byte[] name = readEscaped(in);
            setTableName(bik, name, 0, name.length);
        } else {
            byte[] name = knownName(id);
            setTableName(bik, name, 0, name.length);
        }
        byte[] row = readEscaped(in);
        byte[] cf = readEscaped(in);
        byte[] cq = readEscaped(in);
        byte[] cv = readEscaped(in);
        long ts = decodeTimestamp(in.readLong());
        boolean deleted = decodeDeleted(in.readByte());
        bik.key = new Key(row, cf, cq, cv, ts, deleted, false);
    }

    private byte[] knownName(int id) throws IOException {
        if (id >= dictionary.size()) {
            throw new IOException(dictionary.unknownIdMessage(id));
        }
        return dictionary.nameBytes(id);
    }

    private static byte[] readEscaped(DataInput in) throws IOException {
        byte[] buf = new byte[32];
        int n = 0;
        for (;;) {
            byte x = in.readByte();
            if (x == 0) {
                byte next = in.readByte();
                if (next == 0x01) {
                    return Arrays.copyOf(buf, n);
                }
                if (next != (byte) 0xFF) {
                    throw badEscape(next);
                }
            }
            if (n == buf.length) {
                buf = Arrays.copyOf(buf, n * 2);
            }
            buf[n++] = x;
        }
    }

    /**
     * Unescapes the component that starts at {@code b[p]} into {@code scratch.buf[0, n)}: each 0x00 0xFF becomes 0x00, and the 0x00 0x01 terminator ends the
     * component. One pass, eight bytes at a time (SWAR, see {@link #zeroLanes}):
     * <ul>
     * <li>Load the next eight bytes and store all eight at {@code scratch.buf[n]}, one 8-byte load and one 8-byte store.</li>
     * <li>If none of them is 0x00, keep all eight and go on.</li>
     * <li>If the first 0x00 is in lane k, keep only the k bytes before it. The bytes stored after them lie past {@code n}, where the next store overwrites them
     * or the copy-out ignores them; that is why {@code scratch.buf} always has 8 bytes of room past {@code n}. Then the byte after the 0x00 decides: 0xFF means
     * a 0x00 of the data, which is written, and both bytes are skipped; 0x01 ends the component.</li>
     * </ul>
     * A word may run past the terminator into the next component; those bytes are inside the buffer and are never kept. With fewer than eight bytes left before
     * {@code end} the loop goes one byte at a time, so it never reads at or past {@code end}.
     * <p>
     * Example, {@code FIELD\0value}: {@code 46 49 45 4C 44 00 FF 76 | 61 6C 75 65 00 01 ..}. The first word's first 0x00 is in lane 5: keep {@code FIELD}, see
     * 0xFF, write 0x00, continue at {@code 76}. The next word ({@code 76 61 6C 75 65 00 01 ..}) has its first 0x00 in lane 5: keep {@code value}, see 0x01,
     * done: 11 bytes from two words.
     *
     * @param b
     *            the buffer
     * @param p
     *            where the component starts
     * @param end
     *            the buffer's limit ({@code DataInputBuffer.getLength()}); no byte at or past it is read
     * @param scratch
     *            this thread's scratch; its {@code buf} may be replaced by a larger array
     * @return the unescaped length in the high 32 bits ({@link #unescapedLength}) and the position just past the terminator in the low 32 bits
     *         ({@link #nextPosition})
     * @throws EOFException
     *             if {@code end} comes before the terminator
     * @throws IOException
     *             if a 0x00 is followed by anything but 0xFF or 0x01
     */
    static long unescapeInto(byte[] b, int p, int end, Scratch scratch) throws IOException {
        byte[] s = scratch.buf;
        int n = 0;
        for (;;) {
            // the 8-byte store below needs 8 bytes of room past n, even when it keeps fewer
            if (s.length - n < 8) {
                s = scratch.grow(n + 8);
            }
            // the index in b of the next 0x00
            int zero;
            if (end - p >= 8) {
                long v = (long) LONG_LE.get(b, p);
                LONG_LE.set(s, n, v);
                long t = zeroLanes(v);
                if (t == 0) {
                    n += 8;
                    p += 8;
                    continue;
                }
                // the lowest set bit is the top bit of the first 0x00's lane: bit 8k + 7 for lane k
                int k = Long.numberOfTrailingZeros(t) >>> 3;
                n += k;
                zero = p + k;
            } else {
                if (p >= end) {
                    throw unterminated();
                }
                byte x = b[p];
                if (x != 0) {
                    s[n++] = x;
                    p++;
                    continue;
                }
                zero = p;
            }
            // b[zero] is a 0x00: an escaped 0x00 of the data, or the terminator
            if (zero + 1 >= end) {
                throw unterminated();
            }
            byte next = b[zero + 1];
            if (next == 0x01) {
                return ((long) n << 32) | (zero + 2);
            }
            if (next != (byte) 0xFF) {
                throw badEscape(next);
            }
            s[n++] = 0x00;
            p = zero + 2;
        }
    }

    /** the unescaped length, from an {@link #unescapeInto} result */
    private static int unescapedLength(long result) {
        return (int) (result >>> 32);
    }

    /** the position just past the terminator, from an {@link #unescapeInto} result */
    private static int nextPosition(long result) {
        return (int) result;
    }

    private static EOFException unterminated() {
        return new EOFException("Truncated BulkIngestKey record: unterminated component");
    }

    private static IOException badEscape(byte next) {
        return new IOException(String.format("Malformed BulkIngestKey record: 0x00 followed by 0x%02X", next & 0xFF));
    }

    // ------------------------------------------------------------------------------------------------------------------
    // SWAR: eight bytes at a time
    // ------------------------------------------------------------------------------------------------------------------

    /** 0x01 in each of the eight byte lanes of a long */
    private static final long LANE_LOW_BITS = 0x0101010101010101L;
    /** 0x80, the top bit, in each of the eight byte lanes of a long */
    private static final long LANE_HIGH_BITS = 0x8080808080808080L;

    /**
     * Tests the eight bytes of {@code v} for 0x00 all at once. This is SWAR, "SIMD within a register": ordinary {@code long} arithmetic in which each byte of
     * the long is a lane. Callers load words little-endian ({@code LONG_LE}), so lane 0, the lowest 8 bits, is the first byte in memory.
     * <p>
     * {@code (v - 0x0101010101010101) & ~v & 0x8080808080808080}, lane by lane:
     * <ul>
     * <li>{@code v - 0x01..01} subtracts 1 from every lane. A 0x00 lane wraps around to 0xFF, which sets its top bit; a lane from 0x01 to 0x80 ends with its
     * top bit clear.</li>
     * <li>{@code & ~v} drops lanes whose top bit was set to begin with: 0x81 to 0xFF still have it after subtracting 1, but are not 0x00.</li>
     * <li>{@code & 0x80..80} keeps only the top bit of each lane.</li>
     * </ul>
     * The subtraction is one 64-bit operation, so a 0x00 lane borrows from the lane above it, and that lane can be flagged without being 0x00: in {@code 00 01}
     * the 0x01 becomes 0x01 - 1 - 1 = 0xFF. A borrow only ever moves to a higher lane, so it only lands above a real 0x00, and every lane below the first 0x00
     * is exact. Hence the result is 0 exactly when no byte is 0x00, and otherwise its lowest set bit is the top bit of the first 0x00, in lane
     * {@code Long.numberOfTrailingZeros(result) >>> 3}. Set bits above that one may be false; callers never use them.
     *
     * @param v
     *            eight bytes, loaded little-endian
     * @return 0 if no byte of {@code v} is 0x00; otherwise a value whose lowest set bit marks the first 0x00
     */
    static long zeroLanes(long v) {
        return (v - LANE_LOW_BITS) & ~v & LANE_HIGH_BITS;
    }

    // ------------------------------------------------------------------------------------------------------------------
    // per-thread scratch
    // ------------------------------------------------------------------------------------------------------------------

    /**
     * A reusable array, one per thread, in which {@link #write} builds a record and {@link #readBuffer} unescapes a component. One per thread because the codec
     * is process-wide and a map task uses it from two threads at once: the map thread writes map output while the spill thread runs the combiner, which reads
     * and writes keys. Every use is finished before its method returns (the record handed to the output, the component copied out), so a write and a read on
     * the same thread can share it.
     */
    static final class Scratch {
        /** enough for a typical record several times over */
        static final int INITIAL = 512;
        /** the largest array kept between records; a larger record gets an array of its own, and a read that grew past this drops it afterwards */
        static final int RETAIN_MAX = 64 * 1024;
        /** the largest array the JVM reliably allocates */
        private static final int MAX_ARRAY = Integer.MAX_VALUE - 8;

        private static final ThreadLocal<Scratch> PER_THREAD = ThreadLocal.withInitial(Scratch::new);

        byte[] buf = new byte[INITIAL];

        static Scratch get() {
            return PER_THREAD.get();
        }

        /**
         * An array of at least {@code size} bytes to build one record in: this thread's array, replaced by a larger one if needed, or, past
         * {@link #RETAIN_MAX}, a new array that is not kept. The caller writes from index 0, so nothing is copied over.
         *
         * @throws IOException
         *             if {@code size} is past the largest array, which takes more than a gigabyte of key, more than a map output buffer can hold
         */
        byte[] forRecord(long size) throws IOException {
            if (size <= buf.length) {
                return buf;
            }
            if (size <= RETAIN_MAX) {
                buf = new byte[(int) Math.min(RETAIN_MAX, Math.max(size, 2L * buf.length))];
                return buf;
            }
            if (size > MAX_ARRAY) {
                throw new IOException("BulkIngestKey too large to serialize: up to " + size + " bytes");
            }
            return new byte[(int) size];
        }

        /** replaces {@link #buf} with an array of at least {@code min} bytes holding the same contents, and returns it */
        byte[] grow(int min) {
            buf = Arrays.copyOf(buf, (int) Math.min(MAX_ARRAY, Math.max(min, 2L * buf.length)));
            return buf;
        }

        /** drops an array that grew past {@link #RETAIN_MAX} */
        void release() {
            if (buf.length > RETAIN_MAX) {
                buf = new byte[INITIAL];
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // compare
    // ------------------------------------------------------------------------------------------------------------------

    @Override
    int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
        int id1 = ((b1[s1] & 0xFF) << 8) | (b1[s1 + 1] & 0xFF);
        int id2 = ((b2[s2] & 0xFF) << 8) | (b2[s2 + 1] & 0xFF);
        boolean inline1 = id1 == INLINE_ID;
        if (inline1 == (id2 == INLINE_ID)) {
            int n = Math.min(l1, l2);
            return WritableComparator.compareBytes(b1, s1, n, b2, s2, n);
        }
        return inline1 ? -Integer.signum(compareKnownToInline(b2, s2, l2, id2, b1, s1, l1)) : compareKnownToInline(b1, s1, l1, id1, b2, s2, l2);
    }

    /** A known table against an inline one: by name, then (only if the names match, which writers never produce) the rest of the records. */
    private int compareKnownToInline(byte[] kb, int ks, int kl, int id, byte[] ib, int is, int il) {
        byte[] name = dictionary.escapedName(id);
        int avail = il - 2;
        int n = Math.min(name.length, avail);
        int r = WritableComparator.compareBytes(name, 0, n, ib, is + 2, n);
        if (r != 0) {
            return r;
        }
        if (n < name.length) {
            // the inline record ended inside the known name: malformed, but order it consistently
            return 1;
        }
        int rest = Math.min(kl - 2, avail - name.length);
        return WritableComparator.compareBytes(kb, ks + 2, rest, ib, is + 2 + name.length, rest);
    }
}
