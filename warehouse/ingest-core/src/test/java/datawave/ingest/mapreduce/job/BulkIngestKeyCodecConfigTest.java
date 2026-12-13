package datawave.ingest.mapreduce.job;

import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.hex;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.population;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.rec;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.serialize;
import static datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.utf8;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import datawave.ingest.mapreduce.job.BulkIngestKeyCodec.Layout;
import datawave.ingest.mapreduce.job.BulkIngestKeyCodecOrderTest.Rec;

/**
 * {@value BulkIngestKeyCodec#LAYOUT_PROPERTY} parsing, the table dictionary built from {@value TableConfigurationUtil#JOB_OUTPUT_TABLE_NAMES}, and how
 * {@link BulkIngestKeyCodec#configure} installs the codec that {@link BulkIngestKey} and its comparator use (plan 2.1, 2.5).
 */
public class BulkIngestKeyCodecConfigTest {

    private BulkIngestKeyCodec saved;

    @BeforeEach
    public void saveCodec() {
        saved = BulkIngestKeyCodec.current();
    }

    @AfterEach
    public void restoreCodec() {
        BulkIngestKeyCodec.installForTesting(saved);
    }

    private static Configuration conf(String layout, String tables) {
        Configuration conf = new Configuration(false);
        if (layout != null) {
            conf.set(BulkIngestKeyCodec.LAYOUT_PROPERTY, layout);
        }
        if (tables != null) {
            conf.set(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES, tables);
        }
        return conf;
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the layout property
    // ------------------------------------------------------------------------------------------------------------------

    @Test
    public void withoutThePropertyTheLayoutIsHeader64() {
        assertEquals(Layout.HEADER64, BulkIngestKeyCodec.validate(conf(null, null)));
        assertEquals(Layout.HEADER64, BulkIngestKeyCodec.validate(conf(null, "shard,edge")));

        BulkIngestKeyCodec.installForTesting(BulkIngestKeyCodec.create(Layout.LEGACY, BulkIngestTableDictionary.EMPTY));
        BulkIngestKeyCodec.configure(conf(null, null));
        assertEquals(Layout.HEADER64, BulkIngestKeyCodec.current().layout);
        assertEquals(BulkIngestTableDictionary.EMPTY, BulkIngestKeyCodec.current().dictionary);

        BulkIngestKeyCodec.configure(conf(null, "shard,edge"));
        assertEquals(Layout.HEADER64, BulkIngestKeyCodec.current().layout);
        assertEquals(BulkIngestTableDictionary.of(Arrays.asList("shard", "edge")), BulkIngestKeyCodec.current().dictionary);
    }

    static Stream<Arguments> validValues() {
        return Stream.of(Arguments.of("header64", Layout.HEADER64), Arguments.of("memcmp", Layout.MEMCMP), Arguments.of("legacy", Layout.LEGACY),
                        Arguments.of("HEADER64", Layout.HEADER64), Arguments.of("Header64", Layout.HEADER64), Arguments.of("MemCmp", Layout.MEMCMP),
                        Arguments.of("MEMCMP", Layout.MEMCMP), Arguments.of("LeGaCy", Layout.LEGACY), Arguments.of("  memcmp  ", Layout.MEMCMP),
                        Arguments.of("\tlegacy\n", Layout.LEGACY), Arguments.of(" Header64\t", Layout.HEADER64));
    }

    @ParameterizedTest(name = "\"{0}\" -> {1}")
    @MethodSource("validValues")
    public void eachValueSelectsItsLayout(String value, Layout expected) throws IOException {
        assertEquals(expected, BulkIngestKeyCodec.validate(conf(value, null)));

        // install something else first, so configure must replace it
        Layout other = expected == Layout.MEMCMP ? Layout.HEADER64 : Layout.MEMCMP;
        BulkIngestKeyCodec.installForTesting(BulkIngestKeyCodec.create(other, BulkIngestTableDictionary.EMPTY));
        BulkIngestKeyCodec.configure(conf(value, "shard,shardIndex"));
        BulkIngestKeyCodec installed = BulkIngestKeyCodec.current();
        assertEquals(expected, installed.layout);

        // and BulkIngestKey writes in that layout
        BulkIngestKeyCodec reference = BulkIngestKeyCodec.create(expected, BulkIngestTableDictionary.of(Arrays.asList("shard", "shardIndex")));
        for (Rec r : population().handPicked) {
            assertArrayEquals(serialize(reference, r.bik), write(r.bik), () -> value + ": " + r);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"bogus", "header", "header-64", "header_64", "mem cmp", "memcmp,legacy", "legacy2", "h64", "MEMCMP!"})
    public void invalidValueIsRejected(String value) {
        assertThrows(IllegalArgumentException.class, () -> BulkIngestKeyCodec.validate(conf(value, null)), value);
        BulkIngestKeyCodec before = BulkIngestKeyCodec.current();
        assertThrows(IllegalArgumentException.class, () -> BulkIngestKeyCodec.configure(conf(value, "shard")), value);
        assertSame(before, BulkIngestKeyCodec.current(), "a rejected configuration must not install anything");
        assertThrows(IllegalArgumentException.class, () -> new BulkIngestKey.Comparator().setConf(conf(value, "shard")), value);
        assertSame(before, BulkIngestKeyCodec.current(), "a rejected configuration must not install anything");
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the dictionary
    // ------------------------------------------------------------------------------------------------------------------

    @Test
    public void dictionaryIdsDoNotDependOnOrderDuplicatesOrWhitespace() {
        // byte order: 'D' (0x44) sorts before 'd' (0x64)
        List<String> expected = Arrays.asList("DatawaveMetadata", "dateIndex", "edge", "errorShard", "shard", "shardIndex", "shardReverseIndex");

        BulkIngestTableDictionary d1 = BulkIngestTableDictionary.fromConf(conf(null, String.join(",", expected)));
        BulkIngestTableDictionary d2 = BulkIngestTableDictionary
                        .fromConf(conf(null, " errorShard , edge,shard,\tshardIndex\n,DatawaveMetadata,shard,dateIndex,  shardReverseIndex,edge,edge"));
        List<String> shuffled = new ArrayList<>(expected);
        Collections.shuffle(shuffled, new Random(3));
        shuffled.add(expected.get(2));
        BulkIngestTableDictionary d3 = BulkIngestTableDictionary.of(shuffled);

        for (BulkIngestTableDictionary d : Arrays.asList(d1, d2, d3)) {
            assertEquals(d1, d);
            assertEquals(d1.hashCode(), d.hashCode());
            assertEquals(expected.size(), d.size());
            assertEquals(expected.size(), d.configuredTables());
            for (int id = 0; id < expected.size(); id++) {
                assertEquals(id, d.idFor(new Text(expected.get(id))), expected.get(id));
                assertArrayEquals(utf8(expected.get(id)), d.nameBytes(id));
            }
            assertEquals(-1, d.idFor(new Text("shardIndexX")));
            assertEquals(-1, d.idFor(new Text(" shard")));
        }
        for (Layout layout : Layout.values()) {
            assertEquals(BulkIngestKeyCodec.create(layout, d1), BulkIngestKeyCodec.create(layout, d2));
        }
    }

    @Test
    public void dictionaryIdsFollowUnsignedByteOrder() {
        // UTF-8 byte order differs from String (UTF-16) order: U+FFFD is EF BF BD, U+1F600 is F0 9F 98 80, but its surrogate D83D sorts below FFFD
        String[] names = {"a", "B", "Z", "_", "é", "�", "😀", "a\u0000", "ab", "\u0000", "~", "\u007F", "\u0080", "aB", "A"};
        List<byte[]> byBytes = new ArrayList<>();
        for (String n : names) {
            byBytes.add(utf8(n));
        }
        byBytes.sort(Arrays::compareUnsigned);
        List<String> byString = new ArrayList<>(Arrays.asList(names));
        Collections.sort(byString);
        List<byte[]> byStringBytes = new ArrayList<>();
        for (String n : byString) {
            byStringBytes.add(utf8(n));
        }
        assertTrue(!Arrays.deepEquals(byBytes.toArray(), byStringBytes.toArray()), "the names must order differently as Strings and as bytes");

        BulkIngestTableDictionary d = BulkIngestTableDictionary.of(Arrays.asList(names));
        for (int id = 0; id < byBytes.size(); id++) {
            byte[] name = byBytes.get(id);
            assertEquals(id, d.idFor(new Text(name)), hex(name));
            assertArrayEquals(name, d.nameBytes(id));
        }
    }

    /** {@code t00000 .. t16382} get the 16,383 ids; the overflow names sort after them; the non-configured names are inline in any case */
    // no 0x00 here: Configuration.getTrimmedStrings trims the whole value, which would strip a NUL at either end of the joined list
    private static final List<String> OVERFLOW = Arrays.asList("t16382+", "t16382a", "t2", "u", "uu");
    private static final List<String> UNCONFIGURED = Arrays.asList("t0000", "t08191\u0000", "t163820", "s", "v", "");

    private static List<String> cappedNames() {
        List<String> names = new ArrayList<>();
        for (int i = 0; i < BulkIngestTableDictionary.MAX_IDS; i++) {
            names.add(String.format("t%05d", i));
        }
        names.addAll(OVERFLOW);
        return names;
    }

    @ParameterizedTest
    @EnumSource(Layout.class)
    public void tablesPastTheCapAreWrittenInlineAndStillOrdered(Layout layout) throws IOException {
        assertEquals(16_383, BulkIngestTableDictionary.MAX_IDS);
        List<String> names = cappedNames();
        List<String> shuffled = new ArrayList<>(names);
        Collections.shuffle(shuffled, new Random(5));
        BulkIngestKeyCodec.configure(conf(layout.name().toLowerCase(), String.join(",", shuffled)));
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.current();
        assertEquals(layout, codec.layout);

        BulkIngestTableDictionary d = BulkIngestTableDictionary.of(names);
        assertEquals(BulkIngestTableDictionary.MAX_IDS, d.size());
        assertEquals(names.size(), d.configuredTables());
        for (int id = 0; id < BulkIngestTableDictionary.MAX_IDS; id += 97) {
            assertEquals(id, d.idFor(new Text(names.get(id))));
        }
        assertEquals(BulkIngestTableDictionary.MAX_IDS - 1, d.idFor(new Text("t16382")));
        for (String overflow : OVERFLOW) {
            assertEquals(-1, d.idFor(new Text(overflow)), overflow);
        }
        if (layout != Layout.LEGACY) {
            assertEquals(d, codec.dictionary);
        }

        // records of known, overflow and unconfigured tables
        List<String> tables = new ArrayList<>(Arrays.asList("t00000", "t00001", "t08191", "t16381", "t16382"));
        tables.addAll(OVERFLOW);
        tables.addAll(UNCONFIGURED);
        List<Rec> recs = new ArrayList<>();
        for (String t : tables) {
            recs.add(rec(utf8(t), "r", "f", "q", "v", 1, false));
            recs.add(rec(utf8(t), "r", "f", "q", "v", 0, false));
            recs.add(rec(utf8(t), "", "", "", "", 1, false));
            recs.add(rec(utf8(t), "r\u0000", "f", "q", "v", 1, true));
        }

        DataOutputBuffer out = new DataOutputBuffer();
        int[] off = new int[recs.size()];
        int[] len = new int[recs.size()];
        for (int i = 0; i < recs.size(); i++) {
            off[i] = out.getLength();
            recs.get(i).bik.write(out);
            len[i] = out.getLength() - off[i];
            byte[] data = out.getData();
            boolean known = d.idFor(recs.get(i).bik.getTableName()) >= 0;
            if (layout == Layout.HEADER64) {
                // header bit 62 is INLINE
                long header = 0;
                for (int b = 0; b < 8; b++) {
                    header = (header << 8) | (data[off[i] + b] & 0xFF);
                }
                assertEquals(!known, (header & (1L << 62)) != 0, "INLINE flag of " + recs.get(i));
                if (known) {
                    assertEquals(d.idFor(recs.get(i).bik.getTableName()), (int) ((header >>> 48) & 0x3FFF), "id lane of " + recs.get(i));
                }
            } else if (layout == Layout.MEMCMP) {
                int id = ((data[off[i]] & 0xFF) << 8) | (data[off[i] + 1] & 0xFF);
                assertEquals(known ? d.idFor(recs.get(i).bik.getTableName()) : 0xFFFF, id, "table id of " + recs.get(i));
            }
        }
        byte[] data = Arrays.copyOf(out.getData(), out.getLength());

        // round trip
        DataInputBuffer in = new DataInputBuffer();
        in.reset(data, data.length);
        BulkIngestKey k = new BulkIngestKey();
        for (int i = 0; i < recs.size(); i++) {
            k.readFields(in);
            assertEquals(off[i] + len[i], in.getPosition());
            assertEquals(recs.get(i).bik, k);
            assertEquals(recs.get(i).bik.getTableName(), k.getTableName());
            assertEquals(recs.get(i).bik.hashCode(), k.hashCode());
        }

        // order, against compareTo and the legacy codec
        BulkIngestKeyCodec legacy = BulkIngestKeyCodec.create(Layout.LEGACY, BulkIngestTableDictionary.EMPTY);
        byte[][] legacyBytes = new byte[recs.size()][];
        for (int i = 0; i < recs.size(); i++) {
            legacyBytes[i] = serialize(legacy, recs.get(i).bik);
        }
        BulkIngestKey.Comparator comparator = new BulkIngestKey.Comparator();
        for (int i = 0; i < recs.size(); i++) {
            for (int j = 0; j < recs.size(); j++) {
                int want = Integer.signum(recs.get(i).bik.compareTo(recs.get(j).bik));
                int got = Integer.signum(comparator.compare(data, off[i], len[i], data, off[j], len[j]));
                int leg = Integer.signum(legacy.compare(legacyBytes[i], 0, legacyBytes[i].length, legacyBytes[j], 0, legacyBytes[j].length));
                if (got != want || leg != want) {
                    fail(layout + ": compare=" + got + " legacy=" + leg + " compareTo=" + want + "\n  a: " + recs.get(i) + "\n  b: " + recs.get(j));
                }
            }
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // installing the codec
    // ------------------------------------------------------------------------------------------------------------------

    @Test
    public void configureWithAnEqualConfigurationIsANoOp() {
        Configuration c1 = conf("memcmp", "shard,edge,shardIndex");
        BulkIngestKeyCodec.configure(c1);
        BulkIngestKeyCodec first = BulkIngestKeyCodec.current();
        assertEquals(Layout.MEMCMP, first.layout);
        assertEquals(3, first.dictionary.size());

        BulkIngestKeyCodec.configure(c1);
        assertSame(first, BulkIngestKeyCodec.current());
        BulkIngestKeyCodec.configure(conf("memcmp", "shard,edge,shardIndex"));
        assertSame(first, BulkIngestKeyCodec.current());
        // reordered, duplicated, padded table names
        BulkIngestKeyCodec.configure(conf("memcmp", " shardIndex, edge,shard,edge"));
        assertSame(first, BulkIngestKeyCodec.current());
        // the same layout spelled differently
        BulkIngestKeyCodec.configure(conf(" MemCmp ", "edge,shard,shardIndex"));
        assertSame(first, BulkIngestKeyCodec.current());
        BulkIngestKeyCodec.configure(null);
        assertSame(first, BulkIngestKeyCodec.current());
        new BulkIngestKey.Comparator().setConf(conf("MEMCMP", "shardIndex,shard,edge"));
        assertSame(first, BulkIngestKeyCodec.current());
        new BulkIngestKey.Comparator().setConf(null);
        assertSame(first, BulkIngestKeyCodec.current());
    }

    @Test
    public void configureWithADifferentConfigurationReplaces() {
        BulkIngestKeyCodec.configure(conf("memcmp", "shard,edge,shardIndex"));
        BulkIngestKeyCodec first = BulkIngestKeyCodec.current();

        BulkIngestKeyCodec.configure(conf("header64", "shard,edge,shardIndex"));
        BulkIngestKeyCodec second = BulkIngestKeyCodec.current();
        assertNotSame(first, second);
        assertEquals(Layout.HEADER64, second.layout);
        assertEquals(first.dictionary, second.dictionary);

        BulkIngestKeyCodec.configure(conf("header64", "shard,edge"));
        BulkIngestKeyCodec third = BulkIngestKeyCodec.current();
        assertNotEquals(second, third);
        assertEquals(Layout.HEADER64, third.layout);
        assertEquals(2, third.dictionary.size());
        assertEquals(-1, third.dictionary.idFor(new Text("shardIndex")));

        BulkIngestKeyCodec.configure(conf("header64", null));
        assertEquals(BulkIngestTableDictionary.EMPTY, BulkIngestKeyCodec.current().dictionary);

        BulkIngestKeyCodec.configure(conf("legacy", "shard"));
        assertEquals(Layout.LEGACY, BulkIngestKeyCodec.current().layout);

        // back to the first configuration: an equal codec again
        BulkIngestKeyCodec.configure(conf("memcmp", "shard,edge,shardIndex"));
        assertEquals(first, BulkIngestKeyCodec.current());
        assertEquals(Layout.MEMCMP, BulkIngestKeyCodec.current().layout);
    }

    @Test
    public void comparatorSetConfInstallsTheCodec() {
        new BulkIngestKey.Comparator().setConf(conf("memcmp", "a,b"));
        assertEquals(Layout.MEMCMP, BulkIngestKeyCodec.current().layout);
        assertEquals(BulkIngestTableDictionary.of(Arrays.asList("a", "b")), BulkIngestKeyCodec.current().dictionary);

        // MapReduce's path for jobs that rely on the registered comparator
        WritableComparator registered = WritableComparator.get(BulkIngestKey.class, conf("legacy", null));
        assertTrue(registered instanceof BulkIngestKey.Comparator, registered.getClass().getName());
        assertEquals(Layout.LEGACY, BulkIngestKeyCodec.current().layout);

        WritableComparator.get(BulkIngestKey.class, conf("header64", "a,b,c"));
        assertEquals(Layout.HEADER64, BulkIngestKeyCodec.current().layout);
        assertEquals(3, BulkIngestKeyCodec.current().dictionary.size());

        WritableComparator.get(BulkIngestKey.class, conf(null, "x"));
        assertEquals(Layout.HEADER64, BulkIngestKeyCodec.current().layout);
        assertEquals(BulkIngestTableDictionary.of(Collections.singletonList("x")), BulkIngestKeyCodec.current().dictionary);
    }

    @ParameterizedTest
    @EnumSource(Layout.class)
    public void bulkIngestKeyDelegatesToTheInstalledCodec(Layout layout) throws IOException {
        // the list ends with a plain name: Configuration.getTrimmedStrings trims the whole value, and "z\0" last would lose its NUL
        BulkIngestKeyCodec.configure(conf(layout.name(), String.join(",", BulkIngestKeyCodecOrderTest.Dict.MISSING_SOME.names()) + ",shardIndex"));
        BulkIngestKeyCodec codec = BulkIngestKeyCodec.current();
        assertEquals(layout, codec.layout);

        List<Rec> recs = population().handPicked;
        byte[][] bytes = new byte[recs.size()][];
        for (int i = 0; i < recs.size(); i++) {
            bytes[i] = write(recs.get(i).bik);
            Rec r = recs.get(i);
            assertArrayEquals(serialize(codec, r.bik), bytes[i], () -> "BulkIngestKey.write differs from the codec for " + r);
        }
        BulkIngestKey.Comparator comparator = new BulkIngestKey.Comparator();
        WritableComparator registered = WritableComparator.get(BulkIngestKey.class);
        for (int i = 0; i < recs.size(); i++) {
            for (int j = 0; j < recs.size(); j += 3) {
                int want = codec.compare(bytes[i], 0, bytes[i].length, bytes[j], 0, bytes[j].length);
                assertEquals(want, comparator.compare(bytes[i], 0, bytes[i].length, bytes[j], 0, bytes[j].length));
                assertEquals(want, registered.compare(bytes[i], 0, bytes[i].length, bytes[j], 0, bytes[j].length));
            }
        }
    }

    private static byte[] write(BulkIngestKey k) throws IOException {
        DataOutputBuffer out = new DataOutputBuffer();
        k.write(out);
        return Arrays.copyOf(out.getData(), out.getLength());
    }

    // ------------------------------------------------------------------------------------------------------------------
    // concurrency and job submission
    // ------------------------------------------------------------------------------------------------------------------

    /** Threads configuring two different jobs while others read: every read sees one of the two complete codecs. */
    @Test
    public void concurrentConfigureAlwaysPublishesACompleteCodec() throws Exception {
        Configuration c1 = conf("header64", "shard,shardIndex,shardReverseIndex");
        Configuration c2 = conf("memcmp", "edge,shard");
        BulkIngestKeyCodec e1 = BulkIngestKeyCodec.create(Layout.HEADER64,
                        BulkIngestTableDictionary.of(Arrays.asList("shard", "shardIndex", "shardReverseIndex")));
        BulkIngestKeyCodec e2 = BulkIngestKeyCodec.create(Layout.MEMCMP, BulkIngestTableDictionary.of(Arrays.asList("edge", "shard")));
        // start from one of the two, so a reader that runs before either configurer still sees a codec this test produced
        BulkIngestKeyCodec.configure(c1);
        ExecutorService pool = Executors.newFixedThreadPool(4);
        try {
            AtomicBoolean done = new AtomicBoolean();
            List<Future<?>> futures = new ArrayList<>();
            for (Configuration c : Arrays.asList(c1, c2)) {
                futures.add(pool.submit(() -> {
                    for (int i = 0; i < 200; i++) {
                        BulkIngestKeyCodec.configure(c);
                    }
                    return null;
                }));
            }
            List<Future<Long>> readers = new ArrayList<>();
            for (int r = 0; r < 2; r++) {
                readers.add(pool.submit(() -> {
                    long reads = 0;
                    while (!done.get() || reads == 0) {
                        BulkIngestKeyCodec current = BulkIngestKeyCodec.current();
                        if (!current.equals(e1) && !current.equals(e2)) {
                            throw new AssertionError("read a codec that neither configuration produced: " + current);
                        }
                        reads++;
                    }
                    return reads;
                }));
            }
            for (Future<?> f : futures) {
                f.get(60, TimeUnit.SECONDS);
            }
            done.set(true);
            for (Future<Long> f : readers) {
                assertTrue(f.get(60, TimeUnit.SECONDS) > 0);
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /** IngestJob validates the layout when it configures the job, and writes the resolved value into the job configuration. */
    @Test
    public void ingestJobRejectsABadLayoutAndPinsAGoodOne(@TempDir java.nio.file.Path tmp) throws Exception {
        IngestJob ingestJob = new IngestJob();
        org.apache.hadoop.fs.Path workDir = new org.apache.hadoop.fs.Path(tmp.toUri());
        // bulk, map-only: configureJob writes only the job.paths file into the work directory
        ingestJob.useMapOnly = true;
        org.apache.hadoop.fs.FileSystem fs = org.apache.hadoop.fs.FileSystem.getLocal(new Configuration());

        Job bad = Job.getInstance(conf("header65", null));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> ingestJob.configureJob(bad, bad.getConfiguration(), workDir, fs));
        assertTrue(e.getMessage().contains(BulkIngestKeyCodec.LAYOUT_PROPERTY), e.getMessage());

        Job unset = Job.getInstance(conf(null, null));
        ingestJob.configureJob(unset, unset.getConfiguration(), workDir, fs);
        assertEquals("header64", unset.getConfiguration().get(BulkIngestKeyCodec.LAYOUT_PROPERTY));

        Job mixedCase = Job.getInstance(conf(" MemCmp ", null));
        ingestJob.configureJob(mixedCase, mixedCase.getConfiguration(), workDir, fs);
        assertEquals("memcmp", mixedCase.getConfiguration().get(BulkIngestKeyCodec.LAYOUT_PROPERTY));
    }
}
