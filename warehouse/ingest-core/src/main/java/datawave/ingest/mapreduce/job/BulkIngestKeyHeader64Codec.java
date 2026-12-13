package datawave.ingest.mapreduce.job;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.accumulo.core.data.ByteSequence;
import org.apache.accumulo.core.data.Key;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.io.WritableUtils;

/**
 * The default layout: the table id and the row, family and qualifier lengths packed into one big-endian {@code long}, followed by the components and an
 * order-preserving fixed-width trailer.
 *
 * <pre>
 * int64 header, big-endian:
 *   bit  63      EXT     a row, family or qualifier length is over 65535: the length lanes are 0 and three int32 lengths follow
 *   bit  62      INLINE  the table is not in the dictionary: the id lane is 0 and vint(nameLen) name follows
 *   bits 48-61   table id
 *   bits 32-47   row length     bits 16-31 family length     bits 0-15 qualifier length
 * [vint(nameLen) name]                       if INLINE
 * [int32 rowLen, int32 cfLen, int32 cqLen]   if EXT
 * row cf cq
 * vint(cvLen) cv
 * int64(ts ^ Long.MAX_VALUE)                 as unsigned big-endian bytes: descending timestamp
 * byte(deleted ? 0 : 1)                      deleted first
 * </pre>
 *
 * The comparator reads both headers with one load each. With no flag set:
 * <ul>
 * <li>Equal headers (same table, same row/family/qualifier lengths): each record's visibility length is decoded from the record. If those are equal too, every
 * byte after the header is aligned and order-preserving, and one unsigned scan decides. Otherwise scan the row, family and qualifier, then compare the
 * visibilities, whose lengths differ, so they cannot tie.</li>
 * <li>Different table ids: the ids decide; they are assigned in table-name order.</li>
 * <li>Otherwise the first differing length lane names the deciding component: scan the aligned components before it, then compare it.</li>
 * </ul>
 * A pair with a flag set takes the general path, which parses both records and compares field by field, comparing an inline table against a known one by name.
 * Nothing on any path depends on the lengths the caller passes.
 */
final class BulkIngestKeyHeader64Codec extends BulkIngestKeyCodec {

    static final long EXT = 1L << 63;
    static final long INLINE = 1L << 62;
    static final long FLAGS = EXT | INLINE;
    static final int ID_SHIFT = 48;
    static final int ID_MASK = 0x3FFF;
    static final int LANE_MAX = 0xFFFF;
    /** the timestamp and deleted flag */
    static final int TRAILER = 9;

    BulkIngestKeyHeader64Codec(BulkIngestTableDictionary dictionary) {
        super(Layout.HEADER64, dictionary);
        if (dictionary.size() > ID_MASK + 1) {
            throw new IllegalArgumentException("dictionary of " + dictionary.size() + " ids does not fit the 14 bit id lane");
        }
    }

    @Override
    void write(BulkIngestKey bik, DataOutput out) throws IOException {
        Key key = bik.key;
        Text table = bik.tableName;
        ByteSequence row = key.getRowData();
        ByteSequence cf = key.getColumnFamilyData();
        ByteSequence cq = key.getColumnQualifierData();
        ByteSequence cv = key.getColumnVisibilityData();
        int rl = row.length();
        int fl = cf.length();
        int ql = cq.length();
        int id = dictionary.idFor(table);
        boolean ext = rl > LANE_MAX || fl > LANE_MAX || ql > LANE_MAX;

        long header = id < 0 ? INLINE : (long) id << ID_SHIFT;
        header |= ext ? EXT : ((long) rl << 32) | ((long) fl << 16) | ql;
        out.writeLong(header);
        if (id < 0) {
            noteInline(table);
            WritableUtils.writeVInt(out, table.getLength());
            out.write(table.getBytes(), 0, table.getLength());
        }
        if (ext) {
            out.writeInt(rl);
            out.writeInt(fl);
            out.writeInt(ql);
        }
        writeBytes(out, row);
        writeBytes(out, cf);
        writeBytes(out, cq);
        WritableUtils.writeVInt(out, cv.length());
        writeBytes(out, cv);
        out.writeLong(encodeTimestamp(key.getTimestamp()));
        out.writeByte(encodeDeleted(key.isDeleted()));
    }

    @Override
    void read(BulkIngestKey bik, DataInput in) throws IOException {
        long header = in.readLong();
        if ((header & INLINE) != 0) {
            int nameLen = WritableUtils.readVInt(in);
            byte[] name = readBytes(in, nameLen);
            setTableName(bik, name, 0, nameLen);
        } else {
            int id = (int) (header >>> ID_SHIFT) & ID_MASK;
            if (id >= dictionary.size()) {
                throw new IOException(dictionary.unknownIdMessage(id));
            }
            byte[] name = dictionary.nameBytes(id);
            setTableName(bik, name, 0, name.length);
        }
        int rl;
        int fl;
        int ql;
        if ((header & EXT) != 0) {
            rl = in.readInt();
            fl = in.readInt();
            ql = in.readInt();
        } else {
            rl = (int) (header >>> 32) & LANE_MAX;
            fl = (int) (header >>> 16) & LANE_MAX;
            ql = (int) header & LANE_MAX;
        }
        byte[] row = readBytes(in, rl);
        byte[] cf = readBytes(in, fl);
        byte[] cq = readBytes(in, ql);
        byte[] cv = readBytes(in, WritableUtils.readVInt(in));
        long ts = decodeTimestamp(in.readLong());
        boolean deleted = decodeDeleted(in.readByte());
        // copy=false: the arrays are ours
        bik.key = new Key(row, cf, cq, cv, ts, deleted, false);
    }

    @Override
    int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
        long h1 = (long) LONG_BE.get(b1, s1);
        long h2 = (long) LONG_BE.get(b2, s2);
        if (((h1 | h2) & FLAGS) != 0) {
            return compareGeneral(b1, s1, h1, b2, s2, h2);
        }
        int d1 = s1 + 8;
        int d2 = s2 + 8;
        if (h1 == h2) {
            // same table and row/family/qualifier lengths: the visibility lengths decide whether the rest is aligned
            int fixed = ((int) (h1 >>> 32) & LANE_MAX) + ((int) (h1 >>> 16) & LANE_MAX) + ((int) h1 & LANE_MAX);
            int v1 = d1 + fixed;
            int v2 = d2 + fixed;
            byte f1 = b1[v1];
            byte f2 = b2[v2];
            if (f1 == f2 && f1 >= 0) {
                // one-byte vint, equal: row..trailer line up
                return compareAligned(b1, d1, b2, d2, fixed + 1 + f1 + TRAILER);
            }
            int vl1 = vintAt(b1, v1);
            int vl2 = vintAt(b2, v2);
            int vs1 = WritableUtils.decodeVIntSize(f1);
            if (vl1 == vl2) {
                return compareAligned(b1, d1, b2, d2, fixed + vs1 + vl1 + TRAILER);
            }
            int r = compareAligned(b1, d1, b2, d2, fixed);
            if (r != 0) {
                return r;
            }
            return WritableComparator.compareBytes(b1, v1 + vs1, vl1, b2, v2 + WritableUtils.decodeVIntSize(f2), vl2);
        }
        int id1 = (int) (h1 >>> ID_SHIFT);
        int id2 = (int) (h2 >>> ID_SHIFT);
        if (id1 != id2) {
            return id1 - id2;
        }
        int rl1 = (int) (h1 >>> 32) & LANE_MAX;
        int rl2 = (int) (h2 >>> 32) & LANE_MAX;
        if (rl1 != rl2) {
            return WritableComparator.compareBytes(b1, d1, rl1, b2, d2, rl2);
        }
        int fl1 = (int) (h1 >>> 16) & LANE_MAX;
        int fl2 = (int) (h2 >>> 16) & LANE_MAX;
        int aligned;
        int dl1;
        int dl2;
        if (fl1 != fl2) {
            aligned = rl1;
            dl1 = fl1;
            dl2 = fl2;
        } else {
            // the headers differ, so the qualifier lengths must
            aligned = rl1 + fl1;
            dl1 = (int) h1 & LANE_MAX;
            dl2 = (int) h2 & LANE_MAX;
        }
        int r = compareAligned(b1, d1, b2, d2, aligned);
        if (r != 0) {
            return r;
        }
        return WritableComparator.compareBytes(b1, d1 + aligned, dl1, b2, d2 + aligned, dl2);
    }

    /** Field by field, for pairs where either record is INLINE or EXT. Allocation-free. */
    private int compareGeneral(byte[] b1, int s1, long h1, byte[] b2, int s2, long h2) {
        int o1 = s1 + 8;
        int o2 = s2 + 8;

        // the table, by name order
        boolean inline1 = (h1 & INLINE) != 0;
        boolean inline2 = (h2 & INLINE) != 0;
        int r;
        if (!inline1 && !inline2) {
            r = ((int) (h1 >>> ID_SHIFT) & ID_MASK) - ((int) (h2 >>> ID_SHIFT) & ID_MASK);
        } else {
            byte[] n1;
            int no1;
            int nl1;
            if (inline1) {
                nl1 = vintAt(b1, o1);
                no1 = o1 + WritableUtils.decodeVIntSize(b1[o1]);
                o1 = no1 + nl1;
                n1 = b1;
            } else {
                n1 = dictionary.nameBytes((int) (h1 >>> ID_SHIFT) & ID_MASK);
                no1 = 0;
                nl1 = n1.length;
            }
            byte[] n2;
            int no2;
            int nl2;
            if (inline2) {
                nl2 = vintAt(b2, o2);
                no2 = o2 + WritableUtils.decodeVIntSize(b2[o2]);
                o2 = no2 + nl2;
                n2 = b2;
            } else {
                n2 = dictionary.nameBytes((int) (h2 >>> ID_SHIFT) & ID_MASK);
                no2 = 0;
                nl2 = n2.length;
            }
            r = WritableComparator.compareBytes(n1, no1, nl1, n2, no2, nl2);
        }
        if (r != 0) {
            return r;
        }

        // row, family, qualifier
        int rl1;
        int fl1;
        int ql1;
        if ((h1 & EXT) != 0) {
            rl1 = (int) INT_BE.get(b1, o1);
            fl1 = (int) INT_BE.get(b1, o1 + 4);
            ql1 = (int) INT_BE.get(b1, o1 + 8);
            o1 += 12;
        } else {
            rl1 = (int) (h1 >>> 32) & LANE_MAX;
            fl1 = (int) (h1 >>> 16) & LANE_MAX;
            ql1 = (int) h1 & LANE_MAX;
        }
        int rl2;
        int fl2;
        int ql2;
        if ((h2 & EXT) != 0) {
            rl2 = (int) INT_BE.get(b2, o2);
            fl2 = (int) INT_BE.get(b2, o2 + 4);
            ql2 = (int) INT_BE.get(b2, o2 + 8);
            o2 += 12;
        } else {
            rl2 = (int) (h2 >>> 32) & LANE_MAX;
            fl2 = (int) (h2 >>> 16) & LANE_MAX;
            ql2 = (int) h2 & LANE_MAX;
        }
        r = WritableComparator.compareBytes(b1, o1, rl1, b2, o2, rl2);
        if (r != 0) {
            return r;
        }
        o1 += rl1;
        o2 += rl2;
        r = WritableComparator.compareBytes(b1, o1, fl1, b2, o2, fl2);
        if (r != 0) {
            return r;
        }
        o1 += fl1;
        o2 += fl2;
        r = WritableComparator.compareBytes(b1, o1, ql1, b2, o2, ql2);
        if (r != 0) {
            return r;
        }
        o1 += ql1;
        o2 += ql2;

        // visibility
        int vl1 = vintAt(b1, o1);
        o1 += WritableUtils.decodeVIntSize(b1[o1]);
        int vl2 = vintAt(b2, o2);
        o2 += WritableUtils.decodeVIntSize(b2[o2]);
        r = WritableComparator.compareBytes(b1, o1, vl1, b2, o2, vl2);
        if (r != 0) {
            return r;
        }

        // the order-preserving trailer
        return compareAligned(b1, o1 + vl1, b2, o2 + vl2, TRAILER);
    }
}
