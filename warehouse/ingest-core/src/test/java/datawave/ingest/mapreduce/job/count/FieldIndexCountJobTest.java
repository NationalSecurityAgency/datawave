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
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.accumulo.minicluster.MiniAccumuloCluster;
import org.apache.accumulo.minicluster.MiniAccumuloConfig;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;
import org.apache.hadoop.util.ToolRunner;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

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

    private String policy(String side, String match) throws IOException {
        Path xml = temp.resolve(side + ".xml");
        Files.writeString(xml, "<ageoffConfiguration><rules><rule><filterClass>datawave.iterators.filter.ColumnQualifierRegexFilter</filterClass>"
                        + "<ttl units=\"s\">6</ttl><matchPattern>" + match + "</matchPattern></rule></rules></ageoffConfiguration>");
        Path properties = temp.resolve(side + ".properties");
        Files.writeString(properties, "ttl=5\nttlUnits=s\nconfigurationFilePath=" + xml.toUri() + "\n");
        return properties.toString();
    }
}
