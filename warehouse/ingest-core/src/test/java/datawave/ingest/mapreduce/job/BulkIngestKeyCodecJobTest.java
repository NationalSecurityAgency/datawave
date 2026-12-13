package datawave.ingest.mapreduce.job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counters;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskCounter;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import datawave.ingest.mapreduce.job.BulkIngestKeyCodec.Layout;

/**
 * Runs a real MapReduce job ({@code LocalJobRunner}) with {@link BulkIngestKey} map output under every layout and table dictionary, and checks that the reducer
 * sees exactly the keys, order and groups that {@link BulkIngestKey#compareTo} defines. The job is tuned to spill several times per map task, run the combiner
 * on every spill and merge (map-side deserialization and re-serialization), merge in several passes, and merge two map outputs on the reduce side, so every
 * path through the codec that MapReduce drives is exercised. Before each job a different codec is installed, so the job passes only if the task installs the
 * codec from the job configuration through {@link BulkIngestKey.Comparator#setConf}.
 */
public class BulkIngestKeyCodecJobTest {

    private static final List<String> KNOWN_TABLES = Arrays.asList("DatawaveMetadata", "errorShard", "sh", "shard", "shardIndex", "shardReverseIndex");
    /** tables missing from the partial dictionary, chosen to be prefixes and extensions of known names */
    private static final List<String> EXTRA_TABLES = Arrays.asList("A", "shar", "shardIndex2", "shardIndeh", "zzz");

    private static final byte[] ALPHABET = {0x00, 0x01, 0x02, 0x7F, (byte) 0x80, (byte) 0xFE, (byte) 0xFF, 'a', 'b'};
    private static final long[] TIMESTAMPS = {Long.MIN_VALUE, Long.MIN_VALUE + 1, -113, -1, 0, 1, 127, 128, 1282048383952L, Long.MAX_VALUE};

    private static final int DISTINCT_KEYS = 2500;
    private static final int RECORDS = 30000;

    private static List<BulkIngestKey> records;
    private static List<String> expected;

    @TempDir
    Path tmp;

    private BulkIngestKeyCodec saved;

    enum Dictionary {
        ALL, PARTIAL, NONE
    }

    static Stream<Arguments> cases() {
        List<Arguments> cases = new ArrayList<>();
        for (Layout layout : Layout.values()) {
            // LEGACY writes every table by name: one dictionary is enough
            for (Dictionary dictionary : layout == Layout.LEGACY ? new Dictionary[] {Dictionary.PARTIAL} : Dictionary.values()) {
                // alternate how the job gets its comparator: set explicitly (IngestJob) or found registered (ShardReindexJob)
                cases.add(Arguments.of(layout, dictionary, (layout.ordinal() + dictionary.ordinal()) % 2 == 0));
            }
        }
        return cases.stream();
    }

    @BeforeAll
    static void generate() {
        Random rand = new Random(0x5EED);
        List<String> tables = new ArrayList<>(KNOWN_TABLES);
        tables.addAll(EXTRA_TABLES);

        List<BulkIngestKey> distinct = new ArrayList<>();
        for (int i = 0; i < DISTINCT_KEYS; i++) {
            Text table = new Text(tables.get(rand.nextInt(tables.size())));
            Key key = new Key(bytes(rand, 1 + rand.nextInt(12)), bytes(rand, rand.nextInt(6)), bytes(rand, rand.nextInt(40)), bytes(rand, rand.nextInt(150)),
                            TIMESTAMPS[rand.nextInt(TIMESTAMPS.length)], rand.nextInt(4) == 0, false);
            distinct.add(new BulkIngestKey(table, key));
        }
        // components over the HEADER64 16 bit lanes
        distinct.add(new BulkIngestKey(new Text("shard"), new Key(bytes(rand, 65536), bytes(rand, 2), bytes(rand, 3), bytes(rand, 4), 5L, false, false)));
        distinct.add(new BulkIngestKey(new Text("shard"), new Key(bytes(rand, 1), bytes(rand, 2), bytes(rand, 70000), bytes(rand, 4), 5L, false, false)));
        distinct.add(new BulkIngestKey(new Text("zzz"), new Key(bytes(rand, 1), bytes(rand, 70000), bytes(rand, 3), bytes(rand, 4), 5L, true, false)));

        records = new ArrayList<>(RECORDS);
        for (int i = 0; i < RECORDS; i++) {
            BulkIngestKey k = distinct.get(i < distinct.size() ? i : rand.nextInt(distinct.size()));
            records.add(new BulkIngestKey(new Text(k.getTableName()), new Key(k.getKey())));
        }
        Collections.shuffle(records, rand);

        TreeMap<BulkIngestKey,List<String>> groups = new TreeMap<>();
        for (int i = 0; i < records.size(); i++) {
            groups.computeIfAbsent(records.get(i), k -> new ArrayList<>()).add(id(i));
        }
        expected = new ArrayList<>(groups.size());
        for (Map.Entry<BulkIngestKey,List<String>> e : groups.entrySet()) {
            expected.add(render(e.getKey()) + '\t' + e.getValue().stream().sorted().collect(Collectors.joining(" ")));
        }
    }

    @BeforeEach
    void save() {
        saved = BulkIngestKeyCodec.current();
    }

    @AfterEach
    void restore() {
        BulkIngestKeyCodec.installForTesting(saved);
    }

    @ParameterizedTest(name = "{0} / {1} dictionary / explicit comparator {2}")
    @MethodSource("cases")
    void jobOutputMatchesCompareTo(Layout layout, Dictionary dictionary, boolean explicitComparator) throws Exception {
        Path input = tmp.resolve("input");
        Files.createDirectories(input);
        // two input files: two map tasks, merged on the reduce side
        try (BufferedWriter w1 = Files.newBufferedWriter(input.resolve("part-0"), StandardCharsets.UTF_8);
                        BufferedWriter w2 = Files.newBufferedWriter(input.resolve("part-1"), StandardCharsets.UTF_8)) {
            for (int i = 0; i < records.size(); i++) {
                BufferedWriter w = (i % 2 == 0) ? w1 : w2;
                w.write(encode(records.get(i), id(i)));
                w.newLine();
            }
        }
        Path output = tmp.resolve("output");

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        conf.set("hadoop.tmp.dir", tmp.resolve("hadoop").toString());
        conf.set("mapreduce.cluster.local.dir", tmp.resolve("local").toString());
        // spill several times per map task, run the combiner on every spill and merge, and merge in several passes
        conf.setInt("mapreduce.task.io.sort.mb", 1);
        conf.set("mapreduce.map.sort.spill.percent", "0.5");
        conf.setInt("mapreduce.task.io.sort.factor", 2);
        conf.setInt("mapreduce.map.combine.minspills", 1);
        conf.set(BulkIngestKeyCodec.LAYOUT_PROPERTY, layout.name().toLowerCase());
        List<String> tables = new ArrayList<>(KNOWN_TABLES);
        switch (dictionary) {
            case ALL:
                tables.addAll(EXTRA_TABLES);
                Collections.reverse(tables);
                conf.set(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES, String.join(",", tables));
                break;
            case PARTIAL:
                conf.set(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES, String.join(",", tables));
                break;
            case NONE:
                break;
        }

        Job job = Job.getInstance(conf, "BulkIngestKeyCodecJobTest-" + layout + "-" + dictionary);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, new org.apache.hadoop.fs.Path(input.toUri()));
        job.setMapperClass(ParseMapper.class);
        job.setMapOutputKeyClass(BulkIngestKey.class);
        job.setMapOutputValueClass(Value.class);
        if (explicitComparator) {
            job.setSortComparatorClass(BulkIngestKey.Comparator.class);
        }
        job.setCombinerClass(JoinCombiner.class);
        job.setReducerClass(RenderReducer.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, new org.apache.hadoop.fs.Path(output.toUri()));

        // a codec the job's tasks must replace: a dictionary of unrelated names, in another layout
        BulkIngestKeyCodec.installForTesting(BulkIngestKeyCodec.create(layout == Layout.HEADER64 ? Layout.MEMCMP : Layout.HEADER64,
                        BulkIngestTableDictionary.of(Arrays.asList("a", "b", "c"))));

        assertTrue(job.waitForCompletion(false), "job failed");

        assertEquals(BulkIngestKeyCodec.create(layout, BulkIngestTableDictionary.fromConf(conf)), BulkIngestKeyCodec.current(),
                        "the task did not install the job's codec");
        Counters counters = job.getCounters();
        assertTrue(counters.findCounter("BulkIngestKeyCodecJobTest", "combined").getValue() > 0, "the combiner never ran");
        long mapOutput = counters.findCounter(TaskCounter.MAP_OUTPUT_RECORDS).getValue();
        assertEquals(RECORDS, mapOutput);
        // the combiner saw every record at its spill and then again at a merge, which re-reads spilled records
        long combineInput = counters.findCounter(TaskCounter.COMBINE_INPUT_RECORDS).getValue();
        assertTrue(combineInput > mapOutput, "expected the combiner to run on merges of several spills; combine input " + combineInput);
        assertEquals(expected.size(), counters.findCounter(TaskCounter.REDUCE_INPUT_GROUPS).getValue(), "reduce input groups");
        List<String> actual = Files.readAllLines(output.resolve("part-r-00000"), StandardCharsets.UTF_8);
        assertEquals(expected.size(), actual.size(), "number of reduce groups");
        for (int i = 0; i < expected.size(); i++) {
            assertEquals(expected.get(i), actual.get(i), "reduce group " + i);
        }
    }

    // ------------------------------------------------------------------------------------------------------------------
    // the job
    // ------------------------------------------------------------------------------------------------------------------

    /** parses {@link #encode} lines */
    public static class ParseMapper extends Mapper<LongWritable,Text,BulkIngestKey,Value> {
        @Override
        protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
            String[] f = line.toString().split(",", -1);
            Key key = new Key(unhex(f[1]), unhex(f[2]), unhex(f[3]), unhex(f[4]), Long.parseLong(f[5]), Boolean.parseBoolean(f[6]), false);
            context.write(new BulkIngestKey(new Text(unhex(f[0])), key), new Value(f[7].getBytes(StandardCharsets.UTF_8)));
        }
    }

    /** joins each group's record ids into one value */
    public static class JoinCombiner extends Reducer<BulkIngestKey,Value,BulkIngestKey,Value> {
        @Override
        protected void reduce(BulkIngestKey key, Iterable<Value> values, Context context) throws IOException, InterruptedException {
            String joined = join(key, values);
            context.getCounter("BulkIngestKeyCodecJobTest", "combined").increment(1);
            context.write(key, new Value(joined.getBytes(StandardCharsets.UTF_8)));
        }
    }

    /** one line per group: the key and its sorted record ids */
    public static class RenderReducer extends Reducer<BulkIngestKey,Value,Text,Text> {
        @Override
        protected void reduce(BulkIngestKey key, Iterable<Value> values, Context context) throws IOException, InterruptedException {
            String rendered = render(key);
            String ids = Arrays.stream(join(key, values).split(" ")).sorted().collect(Collectors.joining(" "));
            context.write(new Text(rendered), new Text(ids));
        }
    }

    /** the group's values joined by spaces, checking that every key MapReduce grouped together is equal to the first */
    private static String join(BulkIngestKey key, Iterable<Value> values) {
        BulkIngestKey first = new BulkIngestKey(new Text(key.getTableName()), new Key(key.getKey()));
        StringBuilder sb = new StringBuilder();
        for (Value v : values) {
            if (!first.equals(key)) {
                throw new IllegalStateException("grouped unequal keys " + first + " and " + key);
            }
            if (sb.length() > 0) {
                sb.append(' ');
            }
            sb.append(v);
        }
        return sb.toString();
    }

    // ------------------------------------------------------------------------------------------------------------------
    // helpers
    // ------------------------------------------------------------------------------------------------------------------

    private static String id(int i) {
        return "r" + i;
    }

    private static String encode(BulkIngestKey bik, String id) {
        Key k = bik.getKey();
        return hex(bik.getTableName().copyBytes()) + ',' + hex(k.getRowData().toArray()) + ',' + hex(k.getColumnFamilyData().toArray()) + ','
                        + hex(k.getColumnQualifierData().toArray()) + ',' + hex(k.getColumnVisibilityData().toArray()) + ',' + k.getTimestamp() + ','
                        + k.isDeleted() + ',' + id;
    }

    static String render(BulkIngestKey bik) {
        Key k = bik.getKey();
        return hex(bik.getTableName().copyBytes()) + ' ' + hex(k.getRowData().toArray()) + ' ' + hex(k.getColumnFamilyData().toArray()) + ' '
                        + hex(k.getColumnQualifierData().toArray()) + ' ' + hex(k.getColumnVisibilityData().toArray()) + ' ' + k.getTimestamp() + ' '
                        + k.isDeleted();
    }

    private static byte[] bytes(Random rand, int n) {
        byte[] b = new byte[n];
        for (int i = 0; i < n; i++) {
            b[i] = ALPHABET[rand.nextInt(ALPHABET.length)];
        }
        return b;
    }

    private static final char[] HEX = "0123456789abcdef".toCharArray();

    private static String hex(byte[] b) {
        char[] c = new char[b.length * 2];
        for (int i = 0; i < b.length; i++) {
            c[2 * i] = HEX[(b[i] >> 4) & 0xF];
            c[2 * i + 1] = HEX[b[i] & 0xF];
        }
        return new String(c);
    }

    private static byte[] unhex(String s) {
        byte[] b = new byte[s.length() / 2];
        for (int i = 0; i < b.length; i++) {
            b[i] = (byte) Integer.parseInt(s.substring(2 * i, 2 * i + 2), 16);
        }
        return b;
    }
}
