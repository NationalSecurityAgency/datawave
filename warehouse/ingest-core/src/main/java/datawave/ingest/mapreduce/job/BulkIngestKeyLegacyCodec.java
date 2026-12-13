package datawave.ingest.mapreduce.job;

import static datawave.ingest.mapreduce.job.BulkIngestKey.Comparator.readBoolean;
import static datawave.ingest.mapreduce.job.BulkIngestKey.Comparator.readVInt;
import static datawave.ingest.mapreduce.job.BulkIngestKey.Comparator.readVLong;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.accumulo.core.data.Key;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.io.WritableUtils;

/**
 * The format and comparator {@link BulkIngestKey} used before table dictionaries, moved here verbatim, including its allocation of a new table name
 * {@link Text} per record:
 *
 * <pre>
 * vint(nameLen) name | vint(rowLen) row | vint(cfLen) cf | vint(cqLen) cq | vint(cvLen) cv | vlong(ts) | bool(deleted)
 * </pre>
 *
 * Kept for one release as the {@code legacy} value of {@value BulkIngestKeyCodec#LAYOUT_PROPERTY}, a rollback; then delete it.
 */
final class BulkIngestKeyLegacyCodec extends BulkIngestKeyCodec {

    static final BulkIngestKeyLegacyCodec INSTANCE = new BulkIngestKeyLegacyCodec();

    private BulkIngestKeyLegacyCodec() {
        super(Layout.LEGACY, BulkIngestTableDictionary.EMPTY);
    }

    @Override
    void write(BulkIngestKey bik, DataOutput out) throws IOException {
        Key key = bik.key;
        writeText(out, bik.tableName);
        // reuse a text object for writing
        Text t = new Text();
        writeText(out, key.getRow(t));
        writeText(out, key.getColumnFamily(t));
        writeText(out, key.getColumnQualifier(t));
        writeText(out, key.getColumnVisibility(t));

        WritableUtils.writeVLong(out, key.getTimestamp());
        out.writeBoolean(key.isDeleted());
    }

    private static void writeText(DataOutput out, Text t) throws IOException {
        WritableUtils.writeVInt(out, t.getLength());
        out.write(t.getBytes(), 0, t.getLength());
    }

    @Override
    void read(BulkIngestKey bik, DataInput in) throws IOException {
        bik.tableName = new Text(readText(in));

        byte[] row = readText(in);
        byte[] cf = readText(in);
        byte[] cq = readText(in);
        byte[] cv = readText(in);

        long ts = WritableUtils.readVLong(in);
        // pass in copy=false to save double allocation of byte[]s
        bik.key = new Key(row, cf, cq, cv, ts, in.readBoolean(), false);
    }

    /* Read in byte[] to save Text object creation */
    private static byte[] readText(DataInput in) throws IOException {
        byte[] data = new byte[WritableUtils.readVInt(in)];
        in.readFully(data, 0, data.length);
        return data;
    }

    @Override
    int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {

        int o1 = s1;
        int o2 = s2;
        int[] startAndLen = {0, 0};
        // 5 parts to read (all Text... vint gives size of Text):
        // table name, row, col fam, col qual, col vis
        for (int i = 0; i < 5; i++) {
            startAndLen[0] = o1;
            // get Text's length in bytes
            int tl1 = readVInt(b1, startAndLen);
            o1 += startAndLen[1];
            startAndLen[0] = o2;
            int tl2 = readVInt(b2, startAndLen);
            o2 += startAndLen[1];

            int result = WritableComparator.compareBytes(b1, o1, tl1, b2, o2, tl2);
            if (result != 0) {
                return result;
            }
            o1 += tl1;
            o2 += tl2;
        }

        // get timestamps (vlong)
        startAndLen[0] = o1;
        long ts1 = readVLong(b1, startAndLen);
        o1 += startAndLen[1];
        startAndLen[0] = o2;
        long ts2 = readVLong(b2, startAndLen);
        o2 += startAndLen[1];

        if (ts1 < ts2) {
            return 1;
        } else if (ts1 > ts2) {
            return -1;
        }

        boolean deleted1 = readBoolean(b1, o1);
        boolean deleted2 = readBoolean(b2, o2);
        if (deleted1 != deleted2) {
            // if deleted=true return -1 indicating a deleted key is 'less than' a non-deleted key, and that
            // the deleted key must be sorted before the non-deleted key
            return (deleted1 ? -1 : 1);
        }

        return 0;
    }
}
