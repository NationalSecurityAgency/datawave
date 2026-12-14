package datawave.ingest.mapreduce.job;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;

import org.apache.accumulo.core.data.Key;
import org.apache.commons.lang.builder.ToStringBuilder;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.io.WritableUtils;

/**
 * Used during bulk ingest to convey the table name to the reducer and stores the key for sorting.
 * <p>
 * Treat the shared table name and Accumulo key as read-only. Direct mutations bypass the cached hash. Use {@link #withTimestamp(long)} to retimestamp a key.
 * <p>
 * The serialized form and the raw {@link Comparator} are those of the installed {@link BulkIngestKeyCodec}, which the job selects with
 * {@value BulkIngestKeyCodec#LAYOUT_PROPERTY} and installs through {@link Comparator#setConf(Configuration)}. Every layout orders records exactly as
 * {@link #compareTo(BulkIngestKey)} orders keys, including keys with the deleted flag set.
 */
public class BulkIngestKey implements WritableComparable<BulkIngestKey> {

    protected Text tableName;
    protected Key key;
    // Many shuffle keys are discarded without ever being hashed. Zero means uncached, so a real zero hash is simply recomputed.
    protected int hashCode;

    public BulkIngestKey() {
        this(new Text(), new Key());
    }

    public BulkIngestKey(Text tableName, Key key) {
        this.tableName = tableName == null ? new Text() : tableName;
        this.key = key;
    }

    public Text getTableName() {
        return tableName;
    }

    public Key getKey() {
        return key;
    }

    /**
     * Returns a key with the requested timestamp, leaving this key usable in hash-based collections.
     *
     * @param timestamp
     *            the output timestamp
     * @return a new bulk key with its own Accumulo key
     */
    public BulkIngestKey withTimestamp(long timestamp) {
        Key copy = new Key(key);
        copy.setTimestamp(timestamp);
        return new BulkIngestKey(tableName, copy);
    }

    /**
     * Build the computed hash code.
     */
    protected void buildHashCode() {
        final int prime = 31;
        int result = 1;
        result = prime * result + ((key == null) ? 0 : key.hashCode());
        result = prime * result + ((tableName == null) ? 0 : tableName.hashCode());
        hashCode = result;
    }

    @Override
    public void readFields(DataInput in) throws IOException {
        hashCode = 0;
        BulkIngestKeyCodec.current().read(this, in);
    }

    @Override
    public void write(DataOutput out) throws IOException {
        BulkIngestKeyCodec.current().write(this, out);
    }

    @Override
    public String toString() {
        return new ToStringBuilder(this).append("tableName", tableName).append("key", key.toString()).toString();
    }

    /**
     * Set and override the table name.
     *
     * @param tableName
     *            the table name
     */
    public void setTableName(final Text tableName) {
        // Other keys may still reference the current table name.
        this.tableName = new Text(tableName);
        hashCode = 0;
    }

    @Override
    public int compareTo(BulkIngestKey other) {
        int result = tableName.compareTo(other.tableName);
        if (result == 0) {
            result = key.compareTo(other.key);
        }
        return result;
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj)
            return true;
        if (obj == null)
            return false;
        if (getClass() != obj.getClass())
            return false;
        BulkIngestKey other = (BulkIngestKey) obj;
        return compareTo(other) == 0;
    }

    @Override
    public int hashCode() {
        if (hashCode == 0) {
            buildHashCode();
        }
        return hashCode;
    }

    /**
     * The raw comparator for serialized {@link BulkIngestKey}s: delegates to the installed {@link BulkIngestKeyCodec}. {@link #setConf(Configuration)} installs
     * the codec the job configuration selects; MapReduce calls it when it obtains the sort comparator, before any key is serialized or deserialized in the
     * task.
     */
    public static class Comparator extends WritableComparator {
        public Comparator() {
            super(BulkIngestKey.class);
        }

        @Override
        public void setConf(Configuration conf) {
            super.setConf(conf);
            BulkIngestKeyCodec.configure(conf);
        }

        @Override
        public int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2) {
            return BulkIngestKeyCodec.current().compare(b1, s1, l1, b2, s2, l2);
        }

        public static boolean readBoolean(byte[] bytes, int start) {
            return (bytes[start] != 0);
        }

        /**
         * Reads a Variable int from a byte[]
         *
         * @see Comparator#readVLong(byte[], int[])
         * @param bytes
         *            payload containing variable int
         * @param startAndLen
         *            index 0 holds the offset into the byte array and position 1 is populated with the length of the bytes
         * @return the value
         */
        public static int readVInt(byte[] bytes, int[] startAndLen) {
            return (int) readVLong(bytes, startAndLen);
        }

        /**
         * Reads a Variable Long from a byte[]. Also returns the variable int size in the second position (index 1) of the startAndLen array. This allows the
         * caller to have access to the VInt size without having to call decode again.
         *
         * @param bytes
         *            payload containing variable long
         * @param startAndLen
         *            index 0 holds the offset into the byte array and position 1 is populated with the length of the bytes
         * @return the value
         */
        public static long readVLong(byte[] bytes, int[] startAndLen) {
            byte firstByte = bytes[startAndLen[0]];
            startAndLen[1] = WritableUtils.decodeVIntSize(firstByte);
            if (startAndLen[1] == 1) {
                return firstByte;
            }
            long i = 0;
            for (int idx = 0; idx < startAndLen[1] - 1; idx++) {
                byte b = bytes[startAndLen[0] + 1 + idx];
                i = i << 8;
                i = i | (b & 0xFF);
            }
            return (WritableUtils.isNegativeVInt(firstByte) ? (i ^ -1L) : i);
        }
    }

    static {
        // register this comparator
        WritableComparator.define(BulkIngestKey.class, new Comparator());
    }
}
