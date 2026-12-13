package datawave.ingest.mapreduce.job;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;

/**
 * The job's output tables, numbered in table-name byte order, so that comparing two ids compares the two names. {@link BulkIngestKeyCodec} layouts write a
 * table as its id when it has one and inline (by name) when it does not; either way every layout sorts tables by name.
 * <p>
 * The source is {@value TableConfigurationUtil#JOB_OUTPUT_TABLE_NAMES}, which {@code IngestJob.setupAndCacheTables} registers at submission and nothing changes
 * at task time, so the map and reduce tasks of one job build equal dictionaries. A job that does not set it gets an empty dictionary: every table is written
 * inline, which is slower but still correct.
 * <p>
 * At most {@link #MAX_IDS} tables get an id, 0 to 16,382: the HEADER64 id lane is 14 bits and MEMCMP reserves 0xFFFF. Tables past the cap - the last in name
 * order - are written inline, as is any table not configured: correct, but a few bytes larger and slower to compare.
 * <p>
 * Immutable, and so thread-safe. The {@link Text} instances it holds are never handed out: a caller could change them through {@link Text#set}.
 */
final class BulkIngestTableDictionary {

    /** the most tables that get an id: ids are 0 to {@code MAX_IDS - 1} */
    static final int MAX_IDS = 0x3FFF;

    static final BulkIngestTableDictionary EMPTY = new BulkIngestTableDictionary(new byte[0][], 0);

    /** every distinct configured name in byte order, including any past the cap; for equality and logging */
    private final byte[][] allNames;
    /** the names that have an id, indexed by id */
    private final byte[][] nameBytes;
    /** {@link #nameBytes} in the MEMCMP escaped form, each followed by its 0x00 0x01 terminator */
    private final byte[][] escapedNames;
    private final Map<Text,Integer> ids;
    private final int hashCode;

    private BulkIngestTableDictionary(byte[][] allNames, int size) {
        this.allNames = allNames;
        this.nameBytes = Arrays.copyOf(allNames, size);
        this.escapedNames = new byte[size][];
        this.ids = new HashMap<>(size * 2);
        for (int id = 0; id < size; id++) {
            escapedNames[id] = escape(nameBytes[id]);
            ids.put(new Text(nameBytes[id]), id);
        }
        this.hashCode = Arrays.deepHashCode(allNames);
    }

    /**
     * @param conf
     *            a job configuration
     * @return the dictionary of the job's {@value TableConfigurationUtil#JOB_OUTPUT_TABLE_NAMES}, or {@link #EMPTY} if it is not set
     */
    static BulkIngestTableDictionary fromConf(Configuration conf) {
        return of(Arrays.asList(conf.getTrimmedStrings(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES)));
    }

    /**
     * @param tableNames
     *            table names, in any order, with duplicates or empty names allowed (both are dropped)
     * @return the dictionary of those names
     */
    static BulkIngestTableDictionary of(Collection<String> tableNames) {
        TreeSet<Text> sorted = new TreeSet<>();
        for (String name : tableNames) {
            if (name != null && !name.isEmpty()) {
                sorted.add(new Text(name));
            }
        }
        if (sorted.isEmpty()) {
            return EMPTY;
        }
        List<byte[]> names = new ArrayList<>(sorted.size());
        for (Text t : sorted) {
            names.add(t.copyBytes());
        }
        return new BulkIngestTableDictionary(names.toArray(new byte[0][]), Math.min(names.size(), MAX_IDS));
    }

    /** @return the number of tables that have an id */
    int size() {
        return nameBytes.length;
    }

    /** @return the number of distinct configured tables, including those past {@link #MAX_IDS} that are written inline */
    int configuredTables() {
        return allNames.length;
    }

    /**
     * @param tableName
     *            a table name
     * @return its id, or -1 if it has none and must be written inline
     */
    int idFor(Text tableName) {
        Integer id = ids.get(tableName);
        return id == null ? -1 : id;
    }

    /**
     * @param id
     *            a table id
     * @return the table's name bytes; the caller must not modify the array
     * @throws IllegalStateException
     *             if the id is not in this dictionary, which means the record was written under a different dictionary
     */
    byte[] nameBytes(int id) {
        checkId(id);
        return nameBytes[id];
    }

    /**
     * @param id
     *            a table id
     * @return the table's name in the MEMCMP escaped form, followed by the 0x00 0x01 terminator; the caller must not modify the array
     * @throws IllegalStateException
     *             if the id is not in this dictionary
     */
    byte[] escapedName(int id) {
        checkId(id);
        return escapedNames[id];
    }

    private void checkId(int id) {
        if (id < 0 || id >= nameBytes.length) {
            throw new IllegalStateException(unknownIdMessage(id));
        }
    }

    String unknownIdMessage(int id) {
        return "Serialized BulkIngestKey has table id " + id + " but this JVM's table dictionary has " + nameBytes.length
                        + " ids: the record was written under a different " + TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES + " or "
                        + BulkIngestKeyCodec.LAYOUT_PROPERTY;
    }

    /** {@code name} with every 0x00 as 0x00 0xFF, then 0x00 0x01 */
    static byte[] escape(byte[] name) {
        int zeros = 0;
        for (byte b : name) {
            if (b == 0) {
                zeros++;
            }
        }
        byte[] out = new byte[name.length + zeros + 2];
        int o = 0;
        for (byte b : name) {
            out[o++] = b;
            if (b == 0) {
                out[o++] = (byte) 0xFF;
            }
        }
        out[o++] = 0x00;
        out[o] = 0x01;
        return out;
    }

    @Override
    public boolean equals(Object o) {
        return this == o || (o instanceof BulkIngestTableDictionary && Arrays.deepEquals(allNames, ((BulkIngestTableDictionary) o).allNames));
    }

    @Override
    public int hashCode() {
        return hashCode;
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder("[");
        for (int i = 0; i < allNames.length; i++) {
            if (i > 0) {
                sb.append(", ");
            }
            sb.append(new String(allNames[i], StandardCharsets.UTF_8));
        }
        return sb.append(']').toString();
    }
}
