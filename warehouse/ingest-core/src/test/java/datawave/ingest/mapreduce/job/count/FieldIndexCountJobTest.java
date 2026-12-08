package datawave.ingest.mapreduce.job.count;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.IteratorSetting;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.admin.NewTableConfiguration;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.iterators.IteratorUtil.IteratorScope;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.accumulo.minicluster.MiniAccumuloCluster;
import org.apache.accumulo.minicluster.MiniAccumuloConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import datawave.iterators.filter.AgeOffConfigParams;
import datawave.iterators.filter.ConfigurableAgeOffFilter;

class FieldIndexCountJobTest {
    @TempDir
    Path temp;

    @Test
    void batchesTabletsAndRespectsExplicitOverrides() throws IOException {
        Job job = Job.getInstance(new Configuration());
        FieldIndexCountJob.configureTabletBatchSize(job);
        assertEquals(32, NLineInputFormat.getNumLinesPerSplit(job));
        for (int size : List.of(1, 8)) {
            NLineInputFormat.setNumLinesPerSplit(job, size);
            FieldIndexCountJob.configureTabletBatchSize(job);
            assertEquals(size, NLineInputFormat.getNumLinesPerSplit(job));
        }
        NLineInputFormat.setNumLinesPerSplit(job, 0);
        assertThrows(IllegalArgumentException.class, () -> FieldIndexCountJob.configureTabletBatchSize(job));
    }

    @Test
    void interleavesManifestEntriesAcrossMaps() throws Exception {
        Job job = Job.getInstance(new Configuration());
        Path manifest = Files.createFile(temp.resolve("tablets"));
        FileInputFormat.addInputPath(job, new org.apache.hadoop.fs.Path(manifest.toUri()));
        NLineInputFormat.setNumLinesPerSplit(job, 3);
        TabletManifestInputFormat format = new TabletManifestInputFormat();
        assertTrue(format.getSplits(job).isEmpty());

        // Four neighboring shards from the busy day must go to four different maps.
        List<String> entries = List.of("20250101_0", "20250101_1", "20250101_2", "20250101_3", "20250102_0", "20250102_1", "20250103_0", "20250103_1",
                        "20250104_0", "20250104_10");
        List<List<String>> expected = List.of(List.of(entries.get(0), entries.get(4), entries.get(8)), List.of(entries.get(1), entries.get(5), entries.get(9)),
                        List.of(entries.get(2), entries.get(6)), List.of(entries.get(3), entries.get(7)));
        String contents = String.join("\r\n", entries);
        Files.writeString(manifest, contents);
        List<InputSplit> splits = format.getSplits(job);
        assertEquals(expected.size(), splits.size());
        TaskAttemptContext context = new TaskAttemptContextImpl(job.getConfiguration(), new TaskAttemptID());
        for (int i = 0; i < splits.size(); i++) {
            InputSplit split = splits.get(i);
            try (RecordReader<LongWritable,Text> reader = format.createRecordReader(split, context)) {
                reader.initialize(split, context);
                for (String entry : expected.get(i)) {
                    assertTrue(reader.nextKeyValue());
                    assertEquals(entry, reader.getCurrentValue().toString());
                    assertEquals(contents.indexOf(entry), reader.getCurrentKey().get());
                }
                assertFalse(reader.nextKeyValue());
            }
        }
    }

    // Exercise missing RFiles in the local job runner without depending on garbage collection timing.
    public static class MissingRFileSystem extends LocalFileSystem {
        static final AtomicBoolean failNext = new AtomicBoolean();

        @Override
        public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize) throws IOException {
            if (path.getName().endsWith(".rf") && failNext.compareAndSet(true, false)) {
                throw new FileNotFoundException(path.toString());
            }
            return super.open(path, bufferSize);
        }
    }

    @Test
    void rejectsMissingUid() {
        assertThrows(IOException.class, () -> FieldIndexCountMapper.eventIdentity(new Key("20250101_0", "fi\0F", "value\0type\0"), new Text()));
    }

    @Test
    void publishesDistinctPersistedEventsOnce() throws Exception {
        MiniAccumuloConfig config = new MiniAccumuloConfig(temp.resolve("accumulo").toFile(), "test");
        config.setNumTservers(1);
        MiniAccumuloCluster cluster = new MiniAccumuloCluster(config);
        cluster.start();
        try {
            Properties props = Accumulo.newClientProperties().to(cluster.getInstanceName(), cluster.getZooKeepers()).as("root", "test").build();
            Path properties = temp.resolve("client.properties");
            try (Writer writer = Files.newBufferedWriter(properties)) {
                props.store(writer, null);
            }
            try (AccumuloClient client = Accumulo.newClient().from(props).build()) {
                client.tableOperations().create("shard");
                client.tableOperations().create("counts");
                client.tableOperations().addSplits("shard", new TreeSet<>(List.of(new Text("20250101_0"))));
                try (BatchWriter writer = client.createBatchWriter("shard")) {
                    Mutation first = new Mutation("20250101_0");
                    first.put("fi\0F", "a\0b\0type\0uid", "1");
                    first.put("fi\0F", "c\0type\0uid", "1");
                    first.put("fi\0F", "c\0other\0uid", "1");
                    first.put("fi\0F", "c\0type\0deleted", 1, "1");
                    first.put("fi\0F", "c\0type\0hidden", new ColumnVisibility("X"), "1");
                    first.put("fi\0BROKEN", "value-without-an-event-identity", "1");
                    first.put("fi\0FF", "c\0type\0wrongfield", "1");
                    for (String qualifier : List.of("a\0dt\0both", "b\0dt\0both", "a\0dt\0old", "b\0dt\0new", "c\0dt\0neither")) {
                        first.put("fi\0COMPARE", qualifier, 5000, "1");
                    }
                    writer.addMutation(first);
                    Mutation second = new Mutation("20250102_1");
                    second.put("fi\0F", "a\0type\0uid", "1");
                    writer.addMutation(second);
                }
                client.tableOperations().flush("shard", null, null, true);
                try (BatchWriter writer = client.createBatchWriter("shard")) {
                    Mutation delete = new Mutation("20250101_0");
                    delete.putDelete("fi\0F", "c\0type\0deleted", 2);
                    writer.addMutation(delete);
                }
                client.tableOperations().flush("shard", null, null, true);

                // Visible to a live scanner, absent from the active RFiles.
                try (BatchWriter writer = client.createBatchWriter("shard")) {
                    Mutation pending = new Mutation("20250102_1");
                    pending.put("fi\0F", "a\0type\0pending", "1");
                    writer.addMutation(pending);
                }

                Configuration conf = new Configuration();
                conf.set("mapreduce.framework.name", "local");
                conf.set("fs.defaultFS", "file:///");
                String[] args = {"shard", "F", "counts", temp.resolve("work").toString(), "2", "-i", cluster.getInstanceName(), "-zk", cluster.getZooKeepers(),
                        "-u", "root", "-p", "test"};
                Configuration missingFileConf = new Configuration(conf);
                missingFileConf.setClass("fs.file.impl", MissingRFileSystem.class, LocalFileSystem.class);
                missingFileConf.setBoolean("fs.file.impl.disable.cache", true);
                missingFileConf.setInt(FieldIndexCountJob.MISSING_FILE_RETRIES, 0);
                MissingRFileSystem.failNext.set(true);
                assertEquals(1, ToolRunner.run(missingFileConf, new FieldIndexCountJob(), args));
                try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
                    assertFalse(scanner.iterator().hasNext());
                }

                missingFileConf.setInt(FieldIndexCountJob.MISSING_FILE_RETRIES, 1);
                MissingRFileSystem.failNext.set(true);
                assertEquals(0, ToolRunner.run(missingFileConf, new FieldIndexCountJob(), args));
                assertFalse(MissingRFileSystem.failNext.get());
                assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));
                String[] legacy = {properties.toString(), "shard", "F", "counts", temp.resolve("work").toString(), "2"};
                assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), legacy));
                args[1] = "MISSING";
                assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));

                args[1] = "BROKEN";
                assertEquals(1, ToolRunner.run(conf, new FieldIndexCountJob(), args));

                Map<String,String> actual = new TreeMap<>();
                try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
                    scanner.forEach(entry -> {
                        Key key = entry.getKey();
                        String row = key.getRow().toString();
                        assertTrue(row.matches("shard\0(F|MISSING)\0[0-9]{8}"));
                        actual.put(row.split("\0")[1] + "/" + key.getColumnFamily() + "/" + key.getColumnQualifier(), entry.getValue().toString());
                    });
                }
                assertEquals(Map.of("F/count/20250101", "2", "F/count/20250102", "1", "F/status/complete", "1", "MISSING/status/complete", "1"), actual);
                verifyComparison(client, conf, args);
                verifyScanAgeOff(client, conf, args);
            }
        } finally {
            cluster.stop();
        }
    }

    private void verifyComparison(AccumuloClient client, Configuration conf, String[] args) throws Exception {
        String[] daily = args.clone();
        daily[1] = "COMPARE";
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), daily));

        // Both policies retain two events, but keep different values of the multivalued event.
        String[] compare = Arrays.copyOf(daily, daily.length + 4);
        compare[daily.length] = "--compare-age-off";
        compare[daily.length + 1] = policy("old", "^a");
        compare[daily.length + 2] = policy("new", "^b");
        compare[daily.length + 3] = "1970-01-01T00:00:10Z";
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));
        compare[daily.length + 1] = "off";
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));

        Map<String,Map<String,String>> rows = new TreeMap<>();
        try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
            scanner.forEach(entry -> {
                Key key = entry.getKey();
                String row = key.getRow().toString();
                if (row.startsWith("shard\0COMPARE\0")) {
                    rows.computeIfAbsent(row, ignored -> new TreeMap<>()).put(key.getColumnFamily() + "/" + key.getColumnQualifier(),
                                    entry.getValue().toString());
                }
            });
        }
        assertEquals(3, rows.size());
        for (Map<String,String> metrics : rows.values()) {
            assertEquals("4", metrics.get("count/20250101"));
            assertEquals("1", metrics.get("status/complete"));
            if (metrics.containsKey("policy/old")) {
                boolean oldDisabled = "off".equals(metrics.get("policy/old"));
                assertEquals(oldDisabled ? "4" : "2", metrics.get("oldRetained/20250101"));
                assertEquals("2", metrics.get("newRetained/20250101"));
                assertEquals(oldDisabled ? "2" : "1", metrics.get("newlyExpired/20250101"));
                assertEquals(oldDisabled ? "0" : "1", metrics.get("newlyRetained/20250101"));
                assertEquals(compare[daily.length + 3], metrics.get("policy/asOf"));
            }
        }
    }

    private void verifyScanAgeOff(AccumuloClient client, Configuration conf, String[] args) throws Exception {
        String[] daily = args.clone();
        daily[0] = "scanShard";
        daily[1] = "SCAN";
        Path xml = temp.resolve("scan-rules.xml");
        Files.writeString(xml, "<ageoffConfiguration><rules><rule><filterClass>datawave.iterators.filter.ColumnQualifierRegexFilter</filterClass>"
                        + "<ttl units=\"d\">4</ttl><matchPattern>^extended</matchPattern></rule></rules></ageoffConfiguration>");
        IteratorSetting ageOff = new IteratorSetting(25, "customRetention", ConfigurableAgeOffFilter.class);
        ageOff.addOption(AgeOffConfigParams.TTL, "1");
        ageOff.addOption(AgeOffConfigParams.TTL_UNITS, "d");
        ageOff.addOption(AgeOffConfigParams.FILTER_CONFIG, xml.toUri().toString());
        client.tableOperations().create("scanShard", new NewTableConfiguration().attachIterator(ageOff, EnumSet.of(IteratorScope.scan)));
        long now = System.currentTimeMillis();
        long day = Duration.ofDays(1).toMillis();
        try (BatchWriter writer = client.createBatchWriter("scanShard")) {
            Mutation mutation = new Mutation("20250101_0");
            mutation.put("fi\0SCAN", "ordinary\0dt\0expired", now - 2 * day, "1");
            mutation.put("fi\0SCAN", "old\0dt\0mixed", now - 2 * day, "1");
            mutation.put("fi\0SCAN", "fresh\0dt\0mixed", now, "1");
            mutation.put("fi\0SCAN", "extended\0dt\0keptByRule", now - 2 * day, "1");
            writer.addMutation(mutation);
        }
        client.tableOperations().flush("scanShard", null, null, true);

        Set<String> visible = new HashSet<>();
        try (Scanner scanner = client.createScanner("scanShard", Authorizations.EMPTY)) {
            scanner.fetchColumnFamily(new Text("fi\0SCAN"));
            scanner.forEach(entry -> visible.add(entry.getKey().getColumnQualifier().toString()));
        }
        assertEquals(Set.of("fresh\0dt\0mixed", "extended\0dt\0keptByRule"), visible);
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), daily));
        String[] compare = Arrays.copyOf(daily, daily.length + 4);
        System.arraycopy(new String[] {"--compare-age-off", "off", "off", Instant.ofEpochMilli(now).toString()}, 0, compare, daily.length, 4);
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));

        int counts = 0;
        try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
            scanner.fetchColumn(new Text("count"), new Text("20250101"));
            for (var entry : scanner) {
                if (entry.getKey().getRow().toString().startsWith("scanShard\0SCAN\0")) {
                    assertEquals(Integer.toString(visible.size()), entry.getValue().toString());
                    counts++;
                }
            }
        }
        assertEquals(2, counts);
    }

    private String policy(String side, String match) throws IOException {
        Path xml = temp.resolve(side + ".xml");
        Files.writeString(xml, "<ageoffConfiguration><rules><rule><filterClass>datawave.iterators.filter.ColumnQualifierRegexFilter</filterClass>"
                        + "<ttl units=\"s\">6</ttl><matchPattern>" + match + "</matchPattern></rule></rules></ageoffConfiguration>");
        Path properties = temp.resolve(side + ".properties");
        Files.writeString(properties, "ttl=5\nttlUnits=s\nconfigurationFilePath=" + xml.toUri() + "\n");
        return properties.toString();
    }
}
