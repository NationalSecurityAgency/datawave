package datawave.ingest.mapreduce.job.count;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.IteratorSetting;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.admin.NewTableConfiguration;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.LoadPlan;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.iterators.IteratorUtil.IteratorScope;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.accumulo.minicluster.MiniAccumuloCluster;
import org.apache.accumulo.minicluster.MiniAccumuloConfig;
import org.apache.commons.io.FileUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.io.ByteWritable;
import org.apache.hadoop.io.DataInputBuffer;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.OutputCommitter;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.TaskType;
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
    void distributesConsecutiveShardsEvenlyAndKeepsEachShardTogether() {
        FieldIndexCountReducer.ShardPartitioner partitioner = new FieldIndexCountReducer.ShardPartitioner();
        ByteWritable value = new ByteWritable();
        int[] shardsPerPartition = new int[7];
        for (int i = 0; i < 70; i++) {
            String shard = "20250101_" + i;
            int partition = partitioner.getPartition(new Text(shard + "\0a\0uid"), value, shardsPerPartition.length);
            assertEquals(partition, partitioner.getPartition(new Text(shard + "\0b\0anotherUid"), value, shardsPerPartition.length));
            shardsPerPartition[partition]++;
        }
        for (int count : shardsPerPartition) {
            assertEquals(10, count);
        }
    }

    @Test
    void interleavesTabletBoundsAcrossMaps() throws Exception {
        TableId id = TableId.of("42");
        List<KeyExtent> extents = new ArrayList<>();
        for (int i = 0; i < 10; i++) {
            extents.add(new KeyExtent(id, i == 9 ? null : new Text("row" + i), i == 0 ? null : new Text("row" + (i - 1))));
        }
        assertTrue(TabletInputFormat.batch(List.of(), 3).isEmpty());
        List<InputSplit> splits = TabletInputFormat.batch(extents, 3);
        assertEquals(4, splits.size());
        for (int i = 0; i < splits.size(); i++) {
            TabletInputFormat.ExtentSplit split = new TabletInputFormat.ExtentSplit();
            DataOutputBuffer out = new DataOutputBuffer();
            ((TabletInputFormat.ExtentSplit) splits.get(i)).write(out);
            DataInputBuffer in = new DataInputBuffer();
            in.reset(out.getData(), out.getLength());
            split.readFields(in);
            try (RecordReader<NullWritable,KeyExtent> reader = new TabletInputFormat().createRecordReader(split, null)) {
                reader.initialize(split, null);
                for (int j = i; j < extents.size(); j += splits.size()) {
                    assertTrue(reader.nextKeyValue());
                    assertEquals(extents.get(j), reader.getCurrentValue());
                }
                assertFalse(reader.nextKeyValue());
            }
        }
    }

    // Exercise missing RFiles in the local job runner without depending on garbage collection timing.
    public static class MissingRFileSystem extends LocalFileSystem {
        static final AtomicInteger failuresRemaining = new AtomicInteger();
        static volatile Runnable onMissingFile;

        @Override
        public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize) throws IOException {
            if (path.getName().endsWith(".rf") && failuresRemaining.getAndUpdate(n -> Math.max(0, n - 1)) > 0) {
                if (onMissingFile != null) {
                    onMissingFile.run();
                }
                throw new FileNotFoundException(path.toString());
            }
            return super.open(path, bufferSize);
        }
    }

    @Test
    void releasesReservationOnSplitFailureAndRetainsItWhenSubmissionIsUncertain() throws Exception {
        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set(FieldIndexCountMapper.PREFIX + "bulkOutput", temp.toString());
        Job job = Job.getInstance(conf);
        job.setOutputFormatClass(FieldIndexCountOutputFormat.class);
        job.setInputFormatClass(TabletInputFormat.class);
        job.getConfiguration().set(TableScanIterators.TABLE_ID, "1");
        var bundle = FieldIndexCountOutputFormat.configure(job, "counts", Map.of(), "row", new ColumnVisibility(), Map.of(), 1);
        assertTrue(FieldIndexCountOutputFormat.reserve(job));
        // Split planning needs Accumulo credentials. Hadoop has already allocated an ID when the planner fails.
        IOException failure = assertThrows(IOException.class, job::submit);
        assertTrue(failure.getMessage().contains("Missing job credential"));
        assertNotNull(job.getJobID());
        FieldIndexCountJob.handleSubmissionFailure(job, bundle, -1, failure);
        assertFalse(Files.exists(Path.of(bundle.toUri())));

        assertTrue(FieldIndexCountOutputFormat.reserve(job));
        job.getConfiguration().setInt(TabletInputFormat.PLANNED_SPLITS, 1);
        FieldIndexCountJob.handleSubmissionFailure(job, bundle, -1, new IOException("Lost submission response"));
        assertThrows(IOException.class, () -> FieldIndexCountOutputFormat.reserve(job));
    }

    @Test
    void rejectsInvalidShardDatesBeforeConnecting() throws Exception {
        String[] base = {"client.properties", "shard", "F", "counts", "1", "--shard-date-range"};
        for (String[] dates : List.of(new String[] {"20250101"}, new String[] {"20250229", "20250301"}, new String[] {"20250101", "20241231"},
                        new String[] {"2025-01-01", "20250102"})) {
            String[] args = Arrays.copyOf(base, base.length + dates.length);
            System.arraycopy(dates, 0, args, base.length, dates.length);
            assertEquals(2, ToolRunner.run(new Configuration(), new FieldIndexCountJob(), args));
        }
    }

    @Test
    void rejectsInvalidVisibilityBeforeConnecting() throws Exception {
        String[] args = {"client.properties", "shard", "F", "counts", "1", "--visibility", "A&"};
        assertEquals(2, ToolRunner.run(new Configuration(), new FieldIndexCountJob(), args));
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
                client.tableOperations().addSplits("shard", new TreeSet<>(List.of(new Text("20241230_0"), new Text("20250101_0"))));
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
                    Mutation sameDay = new Mutation("20250101_11");
                    sameDay.put("fi\0COMPARE", "a\0dt\0both", 5000, "1");
                    sameDay.put("fi\0COMPARE", "b\0dt\0both", 5000, "1");
                    writer.addMutation(sameDay);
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
                    pending.put("fi\0F", "b\0type\0pending", "1");
                    pending.put("fi\0F", "c\0type\0hidden", new ColumnVisibility("X"), "1");
                    writer.addMutation(pending);
                    Mutation outside = new Mutation("20250103_1");
                    outside.put("fi\0F", "a\0type\0outside", "1");
                    writer.addMutation(outside);
                }

                Configuration conf = new Configuration();
                conf.set("mapreduce.framework.name", "local");
                conf.set("fs.defaultFS", "file:///");
                conf.set(FieldIndexCountMapper.PREFIX + "bulkOutput", temp.resolve("bulk").toString());
                String[] args = {"shard", "F", "counts", "2", "-i", cluster.getInstanceName(), "-zk", cluster.getZooKeepers(), "-u", "root", "-p", "test"};
                Configuration capped = new Configuration(conf);
                capped.setInt(MRJobConfig.JOB_MAX_MAP, 0);
                IllegalArgumentException rejected = assertThrows(IllegalArgumentException.class, () -> ToolRunner.run(capped, new FieldIndexCountJob(), args));
                assertTrue(rejected.getMessage().contains("exceeded limit"));
                try (var bundles = Files.list(temp.resolve("bulk"))) {
                    assertEquals(0, bundles.count());
                }
                Configuration missingFileConf = new Configuration(conf);
                missingFileConf.setClass("fs.file.impl", MissingRFileSystem.class, LocalFileSystem.class);
                missingFileConf.setBoolean("fs.file.impl.disable.cache", true);
                missingFileConf.setInt(FieldIndexCountJob.MISSING_FILE_RETRIES, 0);
                MissingRFileSystem.failuresRemaining.set(1);
                assertEquals(1, ToolRunner.run(missingFileConf, new FieldIndexCountJob(), args));
                try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
                    assertFalse(scanner.iterator().hasNext());
                }

                missingFileConf.setInt(FieldIndexCountJob.MISSING_FILE_RETRIES, 1);
                MissingRFileSystem.failuresRemaining.set(1);
                assertEquals(0, ToolRunner.run(missingFileConf, new FieldIndexCountJob(), args));
                assertEquals(0, MissingRFileSystem.failuresRemaining.get());
                assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));
                try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
                    assertFalse(scanner.iterator().hasNext());
                }
                importReady(client);
                String[] legacy = {properties.toString(), "shard", "F", "counts", temp.resolve("work").toString(), "2"};
                assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), legacy));
                args[1] = "MISSING";
                assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));

                args[1] = "BROKEN";
                assertEquals(1, ToolRunner.run(conf, new FieldIndexCountJob(), args));

                importReady(client);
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
                verifyFallback(client, missingFileConf, legacy);
                verifyScanAgeOff(client, missingFileConf, args);
                verifyShardDateRange(client, missingFileConf, legacy);
                verifyMetadataRefresh(client, missingFileConf, args);
                verifyReducerCommits(client, conf);
                assertFalse(Files.exists(temp.resolve("work")));
            }
        } finally {
            cluster.stop();
        }
    }

    private void importReady(AccumuloClient client) throws Exception {
        try (var bundles = Files.newDirectoryStream(temp.resolve("bulk"))) {
            for (Path bundle : bundles) {
                assertTrue(Files.isRegularFile(bundle.resolve("job.complete")), bundle.toString());
                assertEquals(0, Files.size(bundle.resolve("job.paths")));
                try (var files = Files.walk(bundle)) {
                    assertEquals(1, files.filter(path -> path.toString().endsWith(".rf")).count());
                }
                try (var tables = Files.newDirectoryStream(bundle.resolve("mapFiles"))) {
                    for (Path table : tables) {
                        assertTrue(Files.isRegularFile(table.resolve("counts.rf")));
                        LoadPlan plan = LoadPlan.fromJson(Files.readString(table.resolve("accumulo-bulk-loadplan.json")));
                        client.tableOperations().importDirectory(table.toUri().toString()).to(table.getFileName().toString()).plan(plan).tableTime(false)
                                        .load();
                    }
                }
                FileUtils.deleteDirectory(bundle.toFile());
            }
        }
    }

    private void verifyReducerCommits(AccumuloClient client, Configuration conf) throws Exception {
        client.tableOperations().create("commitCounts");
        Job job = Job.getInstance(conf);
        job.setNumReduceTasks(2);
        job.setOutputKeyClass(Key.class);
        job.setOutputValueClass(LongWritable.class);
        var bundle = FieldIndexCountOutputFormat.configure(job, "commitCounts", Map.of(), "observation", new ColumnVisibility(), Map.of(), 123);
        assertTrue(FieldIndexCountOutputFormat.reserve(job));
        assertThrows(IOException.class, () -> FieldIndexCountOutputFormat.reserve(job));
        TaskAttemptContext context = new TaskAttemptContextImpl(job.getConfiguration(), new TaskAttemptID("local", 1, TaskType.REDUCE, 0, 0));
        OutputCommitter committer = new FieldIndexCountOutputFormat().getOutputCommitter(context);
        committer.setupJob(job);
        commitPartition(job, 0, 0, "20250101", 19);
        assertThrows(IOException.class, () -> committer.commitJob(job));
        assertFalse(Files.exists(Path.of(bundle.toUri()).resolve("job.complete")));

        commitPartition(job, 0, 1, "20250101", 2);
        commitPartition(job, 1, 0, "20250101", 3);
        committer.commitJob(job);
        committer.commitJob(job);
        assertFalse(FieldIndexCountOutputFormat.reserve(job));
        assertFalse(FieldIndexCountJob.published(client, "commitCounts", "observation", Authorizations.EMPTY));
        // The default DataWave loader uses the V1 import API. Other scenarios exercise V2 with the generated plan.
        Path directory = Path.of(bundle.toUri());
        Path failures = Files.createDirectory(directory.resolve("failures"));
        client.tableOperations().importDirectory("commitCounts", directory.resolve("mapFiles/commitCounts").toString(), failures.toString(), false);
        try (var files = Files.list(failures)) {
            assertEquals(0, files.count());
        }
        FileUtils.deleteDirectory(directory.toFile());
        committer.commitJob(job);
        assertFalse(Files.exists(Path.of(bundle.toUri())));
        Map<String,String> cells = new TreeMap<>();
        try (Scanner scanner = client.createScanner("commitCounts", Authorizations.EMPTY)) {
            for (var entry : scanner) {
                Key key = entry.getKey();
                assertEquals("observation", key.getRow().toString());
                cells.put(key.getColumnFamily() + "/" + key.getColumnQualifier(), entry.getValue().toString());
            }
        }
        assertEquals(Map.of("count/20250101", "5", "status/complete", "1"), cells);
    }

    private void commitPartition(Job job, int partition, int attempt, String day, long count) throws Exception {
        TaskAttemptContext task = new TaskAttemptContextImpl(job.getConfiguration(), new TaskAttemptID("local", 1, TaskType.REDUCE, partition, attempt));
        FieldIndexCountOutputFormat format = new FieldIndexCountOutputFormat();
        OutputCommitter committer = format.getOutputCommitter(task);
        RecordWriter<Key,LongWritable> writer = format.getRecordWriter(task);
        writer.write(new Key("count", day), new LongWritable(count));
        writer.close(task);
        committer.commitTask(task);
    }

    private void verifyMetadataRefresh(AccumuloClient client, Configuration conf, String[] args) throws Exception {
        String[] jobArgs = args.clone();
        jobArgs[0] = "changingTablets";
        jobArgs[1] = "F";
        client.tableOperations().create(jobArgs[0]);
        try (BatchWriter writer = client.createBatchWriter(jobArgs[0])) {
            Mutation first = new Mutation("20250101_0");
            first.put("fi\0F", "value\0dt\0first", "1");
            writer.addMutation(first);
        }
        client.tableOperations().flush(jobArgs[0], null, null, true);
        // Change both the tablet boundaries and the active files after the mapper's first lookup.
        MissingRFileSystem.onMissingFile = () -> assertDoesNotThrow(() -> {
            client.tableOperations().addSplits(jobArgs[0], new TreeSet<>(List.of(new Text("20250101_1"))));
            try (BatchWriter writer = client.createBatchWriter(jobArgs[0])) {
                Mutation second = new Mutation("20250102_0");
                second.put("fi\0F", "value\0dt\0second", "1");
                writer.addMutation(second);
            }
            client.tableOperations().flush(jobArgs[0], null, null, true);
        });
        try {
            MissingRFileSystem.failuresRemaining.set(1);
            assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), jobArgs));
        } finally {
            MissingRFileSystem.onMissingFile = null;
        }
        importReady(client);
        Map<String,String> counts = new TreeMap<>();
        try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
            scanner.fetchColumnFamily(new Text("count"));
            scanner.forEach(entry -> {
                if (entry.getKey().getRow().toString().startsWith("changingTablets\0F\0")) {
                    counts.put(entry.getKey().getColumnQualifier().toString(), entry.getValue().toString());
                }
            });
        }
        assertEquals(Map.of("20250101", "1", "20250102", "1"), counts);
    }

    private void verifyFallback(AccumuloClient client, Configuration conf, String[] legacy) throws Exception {
        client.tableOperations().create("fallbackCounts");
        String[] args = Arrays.copyOf(legacy, legacy.length + 4);
        args[3] = "fallbackCounts";
        System.arraycopy(new String[] {"--accumulo-fallback", "--shard-date-range", "20250102", "20250102"}, 0, args, legacy.length, 4);
        // The only tablet in range fails its initial file open and the configured retry.
        MissingRFileSystem.failuresRemaining.set(2);
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));
        assertEquals(0, MissingRFileSystem.failuresRemaining.get());
        // One map handles both ranges in split order. Only January 1 needs a live scan.
        Configuration noRetries = new Configuration(conf);
        noRetries.setInt(FieldIndexCountJob.MISSING_FILE_RETRIES, 0);
        noRetries.setInt(NLineInputFormat.LINES_PER_MAP, 32);
        args[legacy.length + 2] = "20250101";
        MissingRFileSystem.failuresRemaining.set(1);
        assertEquals(0, ToolRunner.run(noRetries, new FieldIndexCountJob(), args));
        // A malformed visible FI entry also fails a live scan. The driver must leave that result row unpublished.
        args[2] = "BROKEN";
        MissingRFileSystem.failuresRemaining.set(1);
        assertEquals(1, ToolRunner.run(noRetries, new FieldIndexCountJob(), args));
        importReady(client);
        Map<String,String> cells = new TreeMap<>();
        try (Scanner scanner = client.createScanner("fallbackCounts", Authorizations.EMPTY)) {
            for (var entry : scanner) {
                Key key = entry.getKey();
                String[] row = key.getRow().toString().split("\0");
                assertEquals("F", row[1]);
                cells.put(row[4] + "/" + key.getColumnFamily() + "/" + key.getColumnQualifier(), entry.getValue().toString());
            }
        }
        assertEquals(Map.of("20250102/count/20250102", "2", "20250102/status/complete", "1", "20250101/count/20250101", "2", "20250101/count/20250102", "1",
                        "20250101/status/complete", "1"), cells);
    }

    private void verifyShardDateRange(AccumuloClient client, Configuration conf, String[] legacy) throws Exception {
        // The split at 20250101_0 puts January 1 on two tablets. Both edge tablets also hold an out-of-range shard.
        try (BatchWriter writer = client.createBatchWriter("shard")) {
            for (String shard : List.of("20241231_9", "20250101_10", "20250103_0")) {
                Mutation mutation = new Mutation(shard);
                mutation.put("fi\0F", "v\0dt\0uid", "1");
                writer.addMutation(mutation);
            }
        }
        client.tableOperations().flush("shard", null, null, true);
        String[] args = Arrays.copyOf(legacy, legacy.length + 3);
        args[legacy.length] = "--shard-date-range";
        args[legacy.length + 1] = "20250101";
        args[legacy.length + 2] = "20250101";
        MissingRFileSystem.failuresRemaining.set(1);
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));
        assertEquals(0, MissingRFileSystem.failuresRemaining.get());
        args[legacy.length + 2] = "20250102";
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));

        // The February range lies wholly within an empty tablet. Reading an unrelated tablet's RFile would trip the fault.
        args[legacy.length + 1] = "20240229";
        args[legacy.length + 2] = "20240229";
        MissingRFileSystem.failuresRemaining.set(1);
        try {
            assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), args));
            assertEquals(1, MissingRFileSystem.failuresRemaining.get());
        } finally {
            MissingRFileSystem.failuresRemaining.set(0);
        }

        importReady(client);
        Map<String,String> cells = new TreeMap<>();
        try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
            for (var entry : scanner) {
                Key key = entry.getKey();
                String[] row = key.getRow().toString().split("\0");
                if (row.length == 6 && row[1].equals("F") && row[3].equals("range")) {
                    cells.put(row[5] + "/" + key.getColumnFamily() + "/" + key.getColumnQualifier(), entry.getValue().toString());
                }
            }
        }
        // The flush also persisted the previously in-memory event for January 2.
        assertEquals(Map.of("20250101/count/20250101", "3", "20250101/status/complete", "1", "20250102/count/20250101", "3", "20250102/count/20250102", "2",
                        "20250102/status/complete", "1", "20240229/status/complete", "1"), cells);
    }

    private void verifyComparison(AccumuloClient client, Configuration conf, String[] args) throws Exception {
        String expression = "\"COUNTS&REPORTS\"";
        Authorizations auths = new Authorizations("COUNTS&REPORTS");
        String[] daily = Arrays.copyOf(args, args.length + 2);
        daily[args.length] = "--visibility";
        daily[args.length + 1] = expression;
        daily[1] = "COMPARE";
        assertThrows(IllegalArgumentException.class, () -> ToolRunner.run(conf, new FieldIndexCountJob(), daily));
        client.securityOperations().changeUserAuthorizations(client.whoami(), auths);
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), daily));

        // Both policies retain three events across two shards, but keep different values of each multivalued event.
        String[] compare = Arrays.copyOf(daily, daily.length + 4);
        compare[daily.length] = "--compare-age-off";
        compare[daily.length + 1] = policy("old", "^a");
        compare[daily.length + 2] = policy("new", "^b");
        compare[daily.length + 3] = "1970-01-01T00:00:10Z";
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));
        compare[daily.length + 1] = "off";
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));

        importReady(client);
        assertEquals(0, ToolRunner.run(conf, new FieldIndexCountJob(), compare));
        try (var bundles = Files.list(temp.resolve("bulk"))) {
            assertEquals(0, bundles.count());
        }
        try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
            scanner.forEach(entry -> assertFalse(entry.getKey().getRow().toString().startsWith("shard\0COMPARE\0")));
        }
        Map<String,Map<String,String>> rows = new TreeMap<>();
        try (Scanner scanner = client.createScanner("counts", auths)) {
            scanner.forEach(entry -> {
                Key key = entry.getKey();
                String row = key.getRow().toString();
                if (row.startsWith("shard\0COMPARE\0")) {
                    assertEquals(expression, key.getColumnVisibility().toString());
                    rows.computeIfAbsent(row, ignored -> new TreeMap<>()).put(key.getColumnFamily() + "/" + key.getColumnQualifier(),
                                    entry.getValue().toString());
                }
            });
        }
        assertEquals(3, rows.size());
        for (Map<String,String> metrics : rows.values()) {
            assertEquals("5", metrics.get("count/20250101"));
            assertEquals("1", metrics.get("status/complete"));
            if (metrics.containsKey("policy/old")) {
                boolean oldDisabled = "off".equals(metrics.get("policy/old"));
                assertEquals(oldDisabled ? "5" : "3", metrics.get("oldRetained/20250101"));
                assertEquals("3", metrics.get("newRetained/20250101"));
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
        String[] options = {"--compare-age-off", "off", "off", Instant.ofEpochMilli(now - 2 * day).toString(), "--shard-date-range", "20250101", "20250101",
                "--accumulo-fallback"};
        String[] compare = Arrays.copyOf(daily, daily.length + options.length);
        System.arraycopy(options, 0, compare, daily.length, options.length);
        Configuration noRetries = new Configuration(conf);
        noRetries.setInt(FieldIndexCountJob.MISSING_FILE_RETRIES, 0);
        MissingRFileSystem.failuresRemaining.set(1);
        assertEquals(0, ToolRunner.run(noRetries, new FieldIndexCountJob(), compare));
        assertEquals(0, MissingRFileSystem.failuresRemaining.get());

        importReady(client);
        int counts = 0;
        try (Scanner scanner = client.createScanner("counts", Authorizations.EMPTY)) {
            scanner.fetchColumn(new Text("count"), new Text("20250101"));
            for (var entry : scanner) {
                if (entry.getKey().getRow().toString().startsWith("scanShard\0SCAN\0")) {
                    boolean comparison = entry.getKey().getRow().toString().contains("\0ageoff\0");
                    assertEquals(comparison ? "3" : Integer.toString(visible.size()), entry.getValue().toString());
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
