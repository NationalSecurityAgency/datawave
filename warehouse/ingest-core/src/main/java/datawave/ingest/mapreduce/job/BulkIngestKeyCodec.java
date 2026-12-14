package datawave.ingest.mapreduce.job;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Locale;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import org.apache.accumulo.core.data.ByteSequence;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableUtils;
import org.apache.log4j.Logger;

/**
 * The serialized form of a {@link BulkIngestKey} in map output, spill files and the shuffle, and the raw comparator that sorts it. The form is selected per job
 * by {@value #LAYOUT_PROPERTY}:
 *
 * <pre>
 * header64 (default)  int64 header [EXT:1 INLINE:1 tableId:14 rowLen:16 cfLen:16 cqLen:16]
 *                     [vint(nameLen) name if INLINE] [int32 rowLen, cfLen, cqLen if EXT]
 *                     row cf cq vint(cvLen) cv int64(ts ^ Long.MAX_VALUE) byte(deleted ? 0 : 1)
 * memcmp              uint16 tableId [esc(name) 00 01 if tableId == 0xFFFF]
 *                     esc(row) 00 01 esc(cf) 00 01 esc(cq) 00 01 esc(cv) 00 01 int64(ts ^ Long.MAX_VALUE) byte(deleted ? 0 : 1)
 * legacy              vint(nameLen) name vint(rowLen) row vint(cfLen) cf vint(cqLen) cq vint(cvLen) cv vlong(ts) bool(deleted)
 * </pre>
 *
 * {@code esc} writes each 0x00 as 0x00 0xFF; 0x00 0x01 ends the component. The table id is the table's index in the job's {@link BulkIngestTableDictionary}; a
 * table that has none is written inline. See {@link BulkIngestKeyHeader64Codec}, {@link BulkIngestKeyMemcmpCodec} and {@link BulkIngestKeyLegacyCodec}.
 * <p>
 * <strong>Ordering contract.</strong> Every layout's raw comparator orders records exactly as {@link BulkIngestKey#compareTo} orders the keys: table name
 * (unsigned bytes), then {@link org.apache.accumulo.core.data.Key#compareTo} (row, family, qualifier, visibility unsigned; timestamp descending; deleted
 * first). Dictionary ids are assigned in table-name order and an inline table compares by name against a known one, so equality and grouping are exact and
 * cross-table order is the same in every layout. MapReduce passes exact key lengths; HEADER64 and LEGACY take each record's extent from the record, so a length
 * that runs past the record does not change their result. MEMCMP relies on its encoding being prefix-free: its result is exact when at least one of the two
 * lengths is exact, and only two equal records both passed over-long lengths can compare non-zero.
 * <p>
 * <strong>How the codec reaches {@code write}/{@code readFields}.</strong> {@link org.apache.hadoop.io.Writable} has no configuration, so the codec is static.
 * {@link BulkIngestKey.Comparator#setConf} calls {@link #configure(Configuration)}; MapReduce obtains the sort comparator, which calls {@code setConf}, before
 * the first key is serialized in a map task and before the shuffle merge in a reduce task, and the combiner runs inside those tasks. Before any configuration
 * the codec is HEADER64 with an empty dictionary (every table inline), which is self-consistent within one JVM.
 * <p>
 * <strong>Invariant: one codec per JVM at a time.</strong> A YARN task JVM runs one task of one job, and uber mode runs one job, so this holds in production.
 * Running two jobs with different layouts or table lists concurrently in one JVM (for example in {@code LocalJobRunner}) is not supported: the last
 * {@code configure} wins for both.
 * <p>
 * The format is job-internal: nothing persists these bytes past the job that wrote them.
 */
public abstract class BulkIngestKeyCodec {

    private static final Logger log = Logger.getLogger(BulkIngestKeyCodec.class);

    // declared before the installed codec: static initializers run in order, and creating that codec loads a subclass
    static final VarHandle LONG_BE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.BIG_ENDIAN);
    static final VarHandle LONG_LE = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.LITTLE_ENDIAN);
    static final VarHandle INT_BE = MethodHandles.byteArrayViewVarHandle(int[].class, ByteOrder.BIG_ENDIAN);

    /** the job property that selects the layout: {@code header64} (default), {@code memcmp} or {@code legacy}; case-insensitive */
    public static final String LAYOUT_PROPERTY = "ingest.bulk.key.layout";

    /** The serialized layouts; see the class documentation. */
    public enum Layout {
        /** packed length header, dictionary table ids; the default */
        HEADER64,
        /** the whole record is byte-comparable: the fastest comparator; write and read escape and unescape each 0x00 byte */
        MEMCMP,
        /** the format before table dictionaries, kept for one release as a rollback */
        LEGACY;

        /**
         * @param value
         *            a {@value #LAYOUT_PROPERTY} value, or null
         * @return the layout it names, {@link #HEADER64} for null or blank
         * @throws IllegalArgumentException
         *             if the value names no layout
         */
        public static Layout parse(String value) {
            if (value == null || value.trim().isEmpty()) {
                return HEADER64;
            }
            String v = value.trim();
            for (Layout layout : values()) {
                if (layout.name().equalsIgnoreCase(v)) {
                    return layout;
                }
            }
            throw new IllegalArgumentException(
                            "Unknown " + LAYOUT_PROPERTY + " '" + value + "'; expected one of " + Arrays.toString(values()).toLowerCase(Locale.ROOT));
        }
    }

    /** the installed codec, with the raw property values it was built from so repeated {@code setConf} calls are cheap */
    private static final class Installed {
        final BulkIngestKeyCodec codec;
        final String layoutValue;
        final String tablesValue;
        /** built by {@link #configure} from a job configuration, rather than the default or {@link #installForTesting} */
        final boolean configured;

        Installed(BulkIngestKeyCodec codec, String layoutValue, String tablesValue, boolean configured) {
            this.codec = codec;
            this.layoutValue = layoutValue;
            this.tablesValue = tablesValue;
            this.configured = configured;
        }

        boolean builtFrom(String layout, String tables) {
            return configured && equalsNullable(layoutValue, layout) && equalsNullable(tablesValue, tables);
        }

        private static boolean equalsNullable(String a, String b) {
            return a == null ? b == null : a.equals(b);
        }
    }

    private static final Object LOCK = new Object();

    private static volatile Installed installed = new Installed(create(Layout.HEADER64, BulkIngestTableDictionary.EMPTY), null, null, false);

    /**
     * Checks the {@value #LAYOUT_PROPERTY} value of a job configuration, so a bad value fails at submission rather than in a task.
     *
     * @param conf
     *            the job configuration
     * @return the layout it selects
     * @throws IllegalArgumentException
     *             if the value names no layout
     */
    public static Layout validate(Configuration conf) {
        return Layout.parse(conf.get(LAYOUT_PROPERTY));
    }

    /**
     * Validates the {@value #LAYOUT_PROPERTY} value of a job configuration and writes the resolved layout back, so every task of the job reads the same value
     * from the job configuration whatever the defaults on its node.
     *
     * @param conf
     *            the job configuration
     * @return the layout it selects
     * @throws IllegalArgumentException
     *             if the value names no layout
     */
    public static Layout validateAndPin(Configuration conf) {
        Layout layout = validate(conf);
        conf.set(LAYOUT_PROPERTY, layout.name().toLowerCase(Locale.ROOT));
        return layout;
    }

    /**
     * Installs the codec the configuration selects: its {@value #LAYOUT_PROPERTY} and the dictionary of its
     * {@value TableConfigurationUtil#JOB_OUTPUT_TABLE_NAMES}. A no-op when the installed codec is equal; otherwise it replaces it.
     *
     * @param conf
     *            the job configuration; null is ignored
     * @throws IllegalArgumentException
     *             if {@value #LAYOUT_PROPERTY} names no layout
     */
    public static void configure(Configuration conf) {
        if (conf == null) {
            return;
        }
        String layoutValue = conf.get(LAYOUT_PROPERTY);
        String tablesValue = conf.get(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES);
        if (installed.builtFrom(layoutValue, tablesValue)) {
            return;
        }
        BulkIngestTableDictionary dictionary = BulkIngestTableDictionary.fromConf(conf);
        BulkIngestKeyCodec next = create(Layout.parse(layoutValue), dictionary);
        Installed previous;
        synchronized (LOCK) {
            previous = installed;
            if (next.equals(previous.codec)) {
                // an equal codec from different raw values (e.g. reordered table names): keep the instance, remember the values
                installed = new Installed(previous.codec, layoutValue, tablesValue, true);
                return;
            }
            installed = new Installed(next, layoutValue, tablesValue, true);
        }
        if (previous.configured) {
            // a second job configuration in this JVM: fine when jobs run one after another (LocalJobRunner), but a record written under one codec
            // cannot be read under the other, and a shifted dictionary id is not detected
            log.warn("Replaced BulkIngestKey codec " + previous.codec + " with " + next + ". Jobs whose " + LAYOUT_PROPERTY + " or "
                            + TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES + " differ must not run concurrently in one JVM.");
        } else {
            log.info("Installed BulkIngestKey codec " + next);
        }
        if (dictionary.configuredTables() > dictionary.size()) {
            log.warn(dictionary.configuredTables() + " output tables exceed the " + BulkIngestTableDictionary.MAX_IDS + " table ids of the "
                            + "BulkIngestKey table dictionary; " + (dictionary.configuredTables() - dictionary.size())
                            + " tables are written by name, which sorts more slowly");
        }
    }

    /** @return the installed codec */
    static BulkIngestKeyCodec current() {
        return installed.codec;
    }

    /**
     * Installs a codec regardless of any configuration, for tests. The next {@link #configure(Configuration)} replaces it.
     *
     * @param codec
     *            the codec to install
     * @return the codec it replaced, to restore afterwards
     */
    static BulkIngestKeyCodec installForTesting(BulkIngestKeyCodec codec) {
        synchronized (LOCK) {
            BulkIngestKeyCodec previous = installed.codec;
            installed = new Installed(codec, null, null, false);
            return previous;
        }
    }

    /**
     * @param layout
     *            the layout
     * @param dictionary
     *            the table dictionary; LEGACY ignores it
     * @return a codec for that layout and dictionary
     */
    static BulkIngestKeyCodec create(Layout layout, BulkIngestTableDictionary dictionary) {
        switch (layout) {
            case HEADER64:
                return new BulkIngestKeyHeader64Codec(dictionary);
            case MEMCMP:
                return new BulkIngestKeyMemcmpCodec(dictionary);
            case LEGACY:
                return BulkIngestKeyLegacyCodec.INSTANCE;
            default:
                throw new IllegalArgumentException("Unhandled layout " + layout);
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the codec
    // ------------------------------------------------------------------------------------------------------------------

    final Layout layout;
    final BulkIngestTableDictionary dictionary;

    /** tables written inline that were warned about; bounded by {@link #MAX_INLINE_WARNINGS} */
    private final Set<Text> inlineWarned = ConcurrentHashMap.newKeySet();
    static final int MAX_INLINE_WARNINGS = 32;

    BulkIngestKeyCodec(Layout layout, BulkIngestTableDictionary dictionary) {
        this.layout = layout;
        this.dictionary = dictionary;
    }

    /**
     * Serializes a key.
     *
     * @param key
     *            the key
     * @param out
     *            the destination
     * @throws IOException
     *             if the output fails
     */
    abstract void write(BulkIngestKey key, DataOutput out) throws IOException;

    /**
     * Deserializes one record into {@code key}, consuming exactly that record's bytes. Sets {@code key.tableName} and {@code key.key}. The caller invalidates
     * the hash code. Never mutates the key's existing table name {@link Text} (others may hold it) and never assigns one the dictionary owns.
     *
     * @param key
     *            the destination
     * @param in
     *            the source, positioned at a record
     * @throws IOException
     *             if the input fails or the record is malformed
     */
    abstract void read(BulkIngestKey key, DataInput in) throws IOException;

    /**
     * The raw comparator; see the ordering contract in the class documentation.
     *
     * @param b1
     *            first buffer
     * @param s1
     *            first record's offset
     * @param l1
     *            first record's length (or more)
     * @param b2
     *            second buffer
     * @param s2
     *            second record's offset
     * @param l2
     *            second record's length (or more)
     * @return negative, zero or positive as the first record sorts before, with, or after the second
     */
    abstract int compare(byte[] b1, int s1, int l1, byte[] b2, int s2, int l2);

    /**
     * Called when a table with no id is written inline. With a configured dictionary that means the table is missing from
     * {@value TableConfigurationUtil#JOB_OUTPUT_TABLE_NAMES}: still correct, but its records are a few bytes larger and every comparison involving them takes
     * the slower general path, so warn once per table.
     */
    void noteInline(Text table) {
        if (dictionary.size() > 0 && inlineWarned.size() < MAX_INLINE_WARNINGS && !inlineWarned.contains(table) && inlineWarned.add(new Text(table))) {
            log.warn("Table '" + table + "' is not in " + TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES + " (" + dictionary.size() + " tables); its "
                            + "BulkIngestKeys are written by name, which is larger and sorts more slowly. Register the table to give it an id.");
        }
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || o.getClass() != getClass()) {
            return false;
        }
        BulkIngestKeyCodec other = (BulkIngestKeyCodec) o;
        return layout == other.layout && dictionary.equals(other.dictionary);
    }

    @Override
    public int hashCode() {
        return 31 * layout.hashCode() + dictionary.hashCode();
    }

    @Override
    public String toString() {
        return layout.name().toLowerCase(Locale.ROOT) + (layout == Layout.LEGACY ? "" : " with " + dictionary.size() + " table ids");
    }

    // ------------------------------------------------------------------------------------------------------------------
    // shared helpers
    // ------------------------------------------------------------------------------------------------------------------

    /** order-preserving timestamp encoding: as an unsigned big-endian long it sorts descending, as Accumulo orders timestamps */
    static long encodeTimestamp(long ts) {
        return ts ^ Long.MAX_VALUE;
    }

    static long decodeTimestamp(long encoded) {
        return encoded ^ Long.MAX_VALUE;
    }

    /** the deleted flag as one order-preserving byte: deleted keys sort first */
    static int encodeDeleted(boolean deleted) {
        return deleted ? 0 : 1;
    }

    static boolean decodeDeleted(byte b) {
        return b == 0;
    }

    /**
     * Decodes the {@link WritableUtils#writeVInt} value at {@code o}; its size is {@link WritableUtils#decodeVIntSize} of the first byte.
     *
     * @param b
     *            buffer
     * @param o
     *            offset of the vint
     * @return the value
     */
    static int vintAt(byte[] b, int o) {
        byte first = b[o];
        if (first >= -112) {
            return first;
        }
        int size = WritableUtils.decodeVIntSize(first);
        long v = 0;
        for (int i = 1; i < size; i++) {
            v = (v << 8) | (b[o + i] & 0xFF);
        }
        return (int) (WritableUtils.isNegativeVInt(first) ? ~v : v);
    }

    /**
     * Unsigned comparison of two equal-length ranges.
     *
     * @return the difference of the first differing unsigned bytes, or 0
     */
    static int compareAligned(byte[] b1, int o1, byte[] b2, int o2, int len) {
        int i = Arrays.mismatch(b1, o1, o1 + len, b2, o2, o2 + len);
        return i < 0 ? 0 : (b1[o1 + i] & 0xFF) - (b2[o2 + i] & 0xFF);
    }

    static void writeBytes(DataOutput out, ByteSequence bs) throws IOException {
        if (bs.isBackedByArray()) {
            out.write(bs.getBackingArray(), bs.offset(), bs.length());
        } else {
            out.write(bs.toArray());
        }
    }

    static byte[] readBytes(DataInput in, int len) throws IOException {
        if (len < 0) {
            throw new IOException("Malformed BulkIngestKey record: negative component length " + len);
        }
        byte[] data = new byte[len];
        in.readFully(data, 0, len);
        return data;
    }

    /**
     * Sets the key's table name without mutating its current {@link Text} and without sharing {@code name}: keeps the current Text when it already holds these
     * bytes (runs of one table, the common case on the reduce side), otherwise assigns a new Text holding a copy.
     */
    static void setTableName(BulkIngestKey key, byte[] name, int off, int len) {
        Text current = key.tableName;
        if (current != null && current.getLength() == len && Arrays.equals(current.getBytes(), 0, len, name, off, off + len)) {
            return;
        }
        Text t = new Text();
        t.set(name, off, len);
        key.tableName = t;
    }

}
