package datawave.ingest.mapreduce.job;

import static datawave.ingest.mapreduce.job.BulkIngestMapFileLoader.BULK_IMPORT_MODE_CONFIG;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.conf.AccumuloConfiguration;
import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.data.ByteSequence;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.LoadPlan;
import org.apache.accumulo.core.data.Value;
import org.apache.commons.codec.binary.Base64;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.JobID;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.TaskID;
import org.apache.hadoop.mapreduce.TaskType;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.apache.hadoop.util.StringUtils;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.mockito.Mockito;

import datawave.ingest.data.config.ingest.AccumuloHelper;
import datawave.ingest.mapreduce.job.BulkIngestMapFileLoader.ImportMode;
import datawave.table.constants.TableName;

public class MultiRFileOutputFormatterTest {

    private static final String JOB_ID = "job_201109071404_1";
    private List<String> filenames = new ArrayList<>();
    protected static final Logger logger = Logger.getLogger(MultiRFileOutputFormatterTest.class);
    protected static Map<String,String> mockedConfiguration = new HashMap<>();

    protected Level testDriverLevel;
    protected Level uutLevel;
    private MultiRFileOutputFormatter formatter;
    private Configuration conf;

    protected boolean checkProcessOutput(List<String> output, String message) {

        boolean results = false;

        for (String msg : output) {

            results = msg.contains(message);

            if (results) {

                break;
            }
        }

        return results;
    }

    protected Configuration createMockConfiguration() {

        MultiRFileOutputFormatterTest.mockedConfiguration.clear();

        Configuration mocked = Mockito.mock(Configuration.class);

        MultiRFileOutputFormatterTest.logger.info(String.format("createMockConfiguration: %d", mocked.hashCode()));

        Mockito.doAnswer(invocationOnMock -> {

            String key = (String) invocationOnMock.getArguments()[0];
            String value = (String) invocationOnMock.getArguments()[1];

            MultiRFileOutputFormatterTest.mockedConfiguration.put(key, value);

            return null;
        }).when(mocked).set(Mockito.any(String.class), Mockito.any(String.class));

        Mockito.doAnswer(invocationOnMock -> {
            if (2 <= invocationOnMock.getArguments().length) {

                String key = (String) invocationOnMock.getArguments()[0];
                String[] values = new String[invocationOnMock.getArguments().length - 1];

                for (int index = 1; index <= values.length; index++) {

                    values[index - 1] = (String) invocationOnMock.getArguments()[index];
                }

                MultiRFileOutputFormatterTest.mockedConfiguration.put(key, StringUtils.arrayToString(values));
            }
            return null;
        }).when(mocked).setStrings(Mockito.any(String.class), Mockito.any(String.class), Mockito.any(String.class));

        Mockito.doAnswer(invocationOnMock -> {
            String key = (String) invocationOnMock.getArguments()[0];
            String value = (String) invocationOnMock.getArguments()[1];

            if (MultiRFileOutputFormatterTest.mockedConfiguration.containsKey(key)) {

                value = MultiRFileOutputFormatterTest.mockedConfiguration.get(key);
            }

            return value;
        }).when(mocked).get(Mockito.any(String.class), Mockito.any(String.class));

        return mocked;
    }

    @BeforeEach
    public void setup() throws Exception {

        testDriverLevel = MultiRFileOutputFormatterTest.logger.getLevel();
        MultiRFileOutputFormatterTest.logger.setLevel(Level.ALL);

        MultiRFileOutputFormatterTest.mockedConfiguration.clear();
    }

    @AfterEach
    public void teardown() {

        MultiRFileOutputFormatterTest.logger.setLevel(testDriverLevel);
        Logger.getLogger(MultiRFileOutputFormatter.class).setLevel(uutLevel);
    }

    @Test
    public void testSetCompressionTypeWithBadType() {

        MultiRFileOutputFormatterTest.logger.info("testSetCompressionTypeWithBadType called...");

        try {

            assertThrows(IllegalArgumentException.class, () -> MultiRFileOutputFormatter.setCompressionType(createMockConfiguration(), "bad-compressor"));

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testSetCompressionTypeWithBadType completed.");

        }
    }

    @ParameterizedTest
    @EnumSource(ImportMode.class)
    public void testReducerRFileRolloverWithoutSplits(ImportMode mode, @TempDir Path output) throws Exception {
        formatter = new MultiRFileOutputFormatter() {
            @Override
            protected void setTableIdsAndConfigs() {
                tableIds = Set.of(TableName.SHARD, TableName.SHARD_INDEX);
                tableConfigs = new HashMap<>();
                tableIds.forEach(table -> tableConfigs.put(table, new ConfigurationCopy(DefaultConfiguration.getInstance())));
            }

            @Override
            protected Set<String> getTableList() {
                return tableIds;
            }
        };
        conf.setEnum(BULK_IMPORT_MODE_CONFIG, mode);
        conf.set("mapred.output.dir", output.toUri().toString());
        conf.set(TableSplitsCache.SPLITS_CACHE_DIR, output.resolve("missing-splits").toUri().toString());
        conf.setBoolean(TableSplitsCache.REFRESH_SPLITS, false);
        MultiRFileOutputFormatter.setRFileLimits(conf, 2, 0);
        TaskAttemptContext context = new TaskAttemptContextImpl(conf, new TaskAttemptID(new TaskID(new JobID(JOB_ID, 1), TaskType.REDUCE, 1), 1));
        var writer = formatter.getRecordWriter(context);
        writeShardEntry(writer, 1);
        writeShardEntry(writer, 7);
        writeShardEntry(writer, 9);
        writer.close(context);

        assertTrue(formatter.shardMapFileRowKeys.isEmpty());
        assertTrue(formatter.shardMapFiles.isEmpty());
        Path work = Path.of(formatter.workDir.toUri());
        Path shard = work.resolve(TableName.SHARD);
        Path first = shard.resolve("shards-r-00001_1.rf");
        Path second = shard.resolve("shards-r-00001_2.rf");
        assertTrue(Files.exists(first));
        assertTrue(Files.exists(second));
        assertFalse(Files.exists(work.resolve(TableName.SHARD_INDEX).resolve("accumulo-bulk-loadplan-r-00001.json")));
        Path comparison = work.resolve("_compare-v1");
        if (mode == ImportMode.V1_V2_COMPARE) {
            for (Path file : List.of(first, second)) {
                assertArrayEquals(Files.readAllBytes(file), Files.readAllBytes(comparison.resolve(TableName.SHARD).resolve(file.getFileName())));
            }
            try (var entries = Files.walk(comparison)) {
                assertEquals(2, entries.filter(path -> path.toString().endsWith(".rf")).count());
            }
        } else {
            assertFalse(Files.exists(comparison));
        }
        Path plan = shard.resolve("accumulo-bulk-loadplan-r-00001.json");
        if (mode == ImportMode.V1) {
            assertFalse(Files.exists(plan));
        } else {
            var expected = LoadPlan.builder().addPlan(LoadPlan.compute(first.toUri())).addPlan(LoadPlan.compute(second.toUri())).build();
            assertEquals(expected.toJson(), Files.readString(plan));
        }
    }

    @Test
    public void testShardRowTrackingWhenRequested() throws Exception {
        MultiRFileOutputFormatter.setGenerateMapFileRowKeys(conf, true);
        var writer = createWriter(formatter, conf);
        writeShardPairs(writer, 2);
        String key = TableName.SHARD + "-shards";
        assertEquals(Set.of(new Text("20100101_1"), new Text("20100101_2")), formatter.shardMapFileRowKeys.get(key));
        assertEquals(formatter.usedWriterPaths.get(key), formatter.shardMapFiles.get(key));
    }

    @Test
    public void testSetCompressionType() {

        MultiRFileOutputFormatterTest.logger.info("testSetCompressionTypeWithBadType called...");

        try {

            String compressionKey = String.format("%s.compression", MultiRFileOutputFormatter.class.getName());

            MultiRFileOutputFormatter.setCompressionType(createMockConfiguration(), null);

            assertFalse(MultiRFileOutputFormatterTest.mockedConfiguration.containsKey(compressionKey),
                            "MultiRFileOutputFormatter.setCompressionType set compression type when it should not have.");

            String expected = "snappy";
            MultiRFileOutputFormatter.setCompressionType(createMockConfiguration(), expected);

            assertEquals(expected, MultiRFileOutputFormatterTest.mockedConfiguration.get(compressionKey),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

            expected = "lzo";
            MultiRFileOutputFormatter.setCompressionType(createMockConfiguration(), expected);

            assertEquals(expected, MultiRFileOutputFormatterTest.mockedConfiguration.get(compressionKey),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

            expected = "gz";
            MultiRFileOutputFormatter.setCompressionType(createMockConfiguration(), expected);

            assertEquals(expected, MultiRFileOutputFormatterTest.mockedConfiguration.get(compressionKey),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

            expected = "none";
            MultiRFileOutputFormatter.setCompressionType(createMockConfiguration(), expected);

            assertEquals(expected, MultiRFileOutputFormatterTest.mockedConfiguration.get(compressionKey),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testSetCompressionTypeWithBadType completed.");

        }
    }

    @Test
    public void testGetCompressionTypeWithoutSetting() {

        MultiRFileOutputFormatterTest.logger.info("testSetCompressionTypeWithBadType called...");

        try {

            String expected = "gz";

            assertEquals(expected, MultiRFileOutputFormatter.getCompressionType(createMockConfiguration()),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testSetCompressionTypeWithBadType completed.");

        }
    }

    @Test
    public void testGetCompressionType() {

        MultiRFileOutputFormatterTest.logger.info("testGetCompressionType called...");

        try {

            Configuration conf = createMockConfiguration();
            String expected = "snappy";
            MultiRFileOutputFormatter.setCompressionType(conf, expected);

            assertEquals(expected, MultiRFileOutputFormatter.getCompressionType(conf),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

            expected = "lzo";
            MultiRFileOutputFormatter.setCompressionType(conf, expected);

            assertEquals(expected, MultiRFileOutputFormatter.getCompressionType(conf),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

            expected = "gz";
            MultiRFileOutputFormatter.setCompressionType(conf, expected);

            assertEquals(expected, MultiRFileOutputFormatter.getCompressionType(conf),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

            expected = "none";
            MultiRFileOutputFormatter.setCompressionType(conf, expected);

            assertEquals(expected, MultiRFileOutputFormatter.getCompressionType(conf),
                            "MultiRFileOutputFormatter.setCompressionType failed to set compression type");

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testGetCompressionType completed.");

        }
    }

    @Test
    public void testSetFileType() {

        MultiRFileOutputFormatterTest.logger.info("testSetFileType called...");

        try {

            String typeKey = String.format("%s.file_type", MultiRFileOutputFormatter.class.getSimpleName());
            Configuration conf = createMockConfiguration();

            assertFalse(MultiRFileOutputFormatterTest.mockedConfiguration.containsKey(typeKey),
                            "mockedConfiguration incorrectly contained a File Type property");

            MultiRFileOutputFormatter.setFileType(conf, null);

            assertFalse(MultiRFileOutputFormatterTest.mockedConfiguration.containsKey(typeKey),
                            "MultiRFileOutputFormatter#setFileType incorrectly added a File Type property");

            MultiRFileOutputFormatter.setFileType(conf, "fileType");

            assertTrue(MultiRFileOutputFormatterTest.mockedConfiguration.containsKey(typeKey),
                            "MultiRFileOutputFormatter#setFileType failed to add a File Type property");
            assertEquals("fileType", MultiRFileOutputFormatterTest.mockedConfiguration.get(typeKey),
                            "MultiRFileOutputFormatter#setFileType failed to retain the expected File Type property value");

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testSetFileType completed.");

        }
    }

    @Test
    public void testSetAccumuloConfiguration() {

        MultiRFileOutputFormatterTest.logger.info("testSetFileType called...");

        try {

            String instance = "instance";
            String username = "user";
            byte[] password = "passw0rd".getBytes();
            String zookeepers = "zookeepers";
            Configuration conf = new Configuration();

            AccumuloHelper.setInstanceName(conf, instance);
            AccumuloHelper.setUsername(conf, username);
            AccumuloHelper.setPassword(conf, password);
            AccumuloHelper.setZooKeepers(conf, zookeepers);

            MultiRFileOutputFormatter.setAccumuloConfiguration(conf);
            createMockConfiguration();

            String instanceKey = String.format("%s.instance.name", MultiRFileOutputFormatter.class.getName());
            String usernameKey = String.format("%s.username", MultiRFileOutputFormatter.class.getName());
            String passwordKey = String.format("%s.password", MultiRFileOutputFormatter.class.getName());
            String zooKeeperKey = String.format("%s.zookeepers", MultiRFileOutputFormatter.class.getName());

            assertEquals(instance, conf.get(instanceKey), "MultiRFileOutputFormatter#setAccumuloConfiguration failed to retain the expected instance value.");
            assertEquals(username, conf.get(usernameKey), "MultiRFileOutputFormatter#setAccumuloConfiguration failed to retain the expected username value.");
            assertEquals(new String(Base64.encodeBase64(password)), conf.get(passwordKey),
                            "MultiRFileOutputFormatter#setAccumuloConfiguration failed to retain the expected password value.");
            assertEquals(zookeepers, conf.get(zooKeeperKey),
                            "MultiRFileOutputFormatter#setAccumuloConfiguration failed to retain the expected zookeepers value.");

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testSetFileType completed.");

        }
    }

    @Test
    public void testCtor() {

        MultiRFileOutputFormatterTest.logger.info("testSetFileType called...");

        try {

            MultiRFileOutputFormatter uut = new MultiRFileOutputFormatter();

            assertNotNull(uut, "MultiRFileOutputFormatter constructor failed to create an instance.");

        } finally {

            MultiRFileOutputFormatterTest.logger.info("testSetFileType completed.");

        }
    }

    private MultiRFileOutputFormatter createFormatter() {
        this.filenames.clear();
        return new MultiRFileOutputFormatter() {
            @Override
            protected Set<String> getTableList() {
                Set<String> tables = new HashSet<>();
                tables.add(TableName.SHARD);
                tables.add(TableName.SHARD_INDEX);
                return tables;
            }

            @Override
            protected void setTableIdsAndConfigs() {
                tableConfigs = new HashMap<>();
                tableConfigs.put(TableName.SHARD, null);
                tableConfigs.put(TableName.SHARD_INDEX, null);
                tableIds = new HashSet<>(Arrays.asList(TableName.SHARD, TableName.SHARD_INDEX));

            }

            @Override
            protected int getSeqFileBlockSize() {
                return 1;
            }

            @Override
            protected Map<Text,String> getShardLocations(String tableName) throws IOException {
                Map<Text,String> locations = new HashMap<>();
                locations.put(new Text("20100101_1"), "server1");
                locations.put(new Text("20100101_2"), "server2");
                return locations;
            }

            @Override
            protected SizeTrackingWriter openWriter(String filename, AccumuloConfiguration tableConf, String table) {
                filenames.add(filename);
                return new SizeTrackingWriter(null) {
                    public void startNewLocalityGroup(String name, Set<ByteSequence> columnFamilies) throws IOException {

                    }

                    public void startDefaultLocalityGroup() throws IOException {

                    }

                    public void append(Key key, Value value) throws IOException {
                        entries++;
                        size += key.getLength() + (value == null ? 0 : value.getSize());
                    }

                    public void close() throws IOException {}

                    public LoadPlan getLoadPlan(String filename) {
                        return LoadPlan.builder().build();
                    }
                };
            }
        };

    }

    @BeforeEach
    public void before() {
        formatter = createFormatter();
        conf = new Configuration();
        conf.set("mapred.output.dir", "/tmp");
        conf.set(SplitsFile.CONFIGURED_SHARDED_TABLE_NAMES, TableName.SHARD);
        conf.setEnum(BULK_IMPORT_MODE_CONFIG, ImportMode.V2);
    }

    @Test
    public void testTableSeparation() throws IOException, InterruptedException {
        RecordWriter<BulkIngestKey,Value> writer = createWriter(formatter, conf);
        writeShardPairs(writer, 2);
        assertNumFileNames(2);
        assertFileNameForShardIndex(0);
        expectShardFiles(1);
    }

    @Test
    public void testTableSeparationWithFilePerShardLoc() throws IOException, InterruptedException {
        MultiRFileOutputFormatter.setGenerateMapFilePerShardLocation(conf, true);
        RecordWriter<BulkIngestKey,Value> writer = createWriter(formatter, conf);
        writeShardPairs(writer, 2);
        assertNumFileNames(3);
        assertFileNameForShardIndex(0);
        assertFileNameForShard(1, "server1", 1);
        assertFileNameForShard(2, "server2", 1);
    }

    @Test
    public void testRFileEntrySizeLimit() throws IOException, InterruptedException, AccumuloSecurityException, AccumuloException, URISyntaxException {
        MultiRFileOutputFormatter.setRFileLimits(conf, 1, 0);
        RecordWriter<BulkIngestKey,Value> writer = createWriter(formatter, conf);
        writeShardPairs(writer, 2);
        assertNumFileNames(5);
        assertFileNameForShardIndex(0);
        expectShardFiles(4);
    }

    private void expectShardFiles(int num) {
        for (int i = 1; i <= num; i++) {
            assertFileNameForShard(i, "shards", i);
        }
    }

    @Test
    public void testRFileFileSizeLimitWithFilePerShardLoc() throws IOException, InterruptedException {
        MultiRFileOutputFormatter.setGenerateMapFilePerShardLocation(conf, true);
        // each key we write is 16 characters total, so a limit of 32 should allow two keys per file
        MultiRFileOutputFormatter.setRFileLimits(conf, 0, 32);
        RecordWriter<BulkIngestKey,Value> writer = createWriter(formatter, conf);
        writeShardPairs(writer, 2);
        assertNumFileNames(3);
        assertFileNameForShardIndex(0);
        assertFileNameForShard(1, "server1", 1);
        assertFileNameForShard(2, "server2", 1);
    }

    @Test
    public void testRFileFileSizeLimit() throws IOException, InterruptedException {
        // each key we write is 16 characters total, so a limit of 32 should allow two keys per file
        MultiRFileOutputFormatter.setRFileLimits(conf, 0, 32);
        TaskAttemptContext context = new TaskAttemptContextImpl(conf, new TaskAttemptID(new TaskID(new JobID(JOB_ID, 1), TaskType.MAP, 1), 1));
        RecordWriter<BulkIngestKey,Value> writer = createWriter(formatter, context);
        writeShardPairs(writer, 3);
        // writer.close(context);
        assertNumFileNames(4);
        assertFileNameForShardIndex(0);
        expectShardFiles(3);
    }

    @Test
    public void testRFileEntrySizeLimitWithFilePerShardLoc() throws IOException, InterruptedException {
        MultiRFileOutputFormatter.setRFileLimits(conf, 1, 0);
        MultiRFileOutputFormatter.setGenerateMapFilePerShardLocation(conf, true);
        RecordWriter<BulkIngestKey,Value> writer = createWriter(formatter, conf);
        assertFileNameForShardIndex(0);
        writeShardPairs(writer, 2);
        assertNumFileNames(5);
        assertFileNameForShardIndex(0);
        assertFileNameForShard(1, "server1", 1);
        assertFileNameForShard(2, "server2", 1);
        assertFileNameForShard(3, "server1", 2);
        assertFileNameForShard(4, "server2", 2);
    }

    private void writeShardPairs(RecordWriter<BulkIngestKey,Value> writer, int numOfPairs) throws IOException, InterruptedException {
        for (int i = 0; i < numOfPairs; i++) {
            writeShardEntry(writer, 1);
            writeShardEntry(writer, 2);
        }
    }

    private void assertFileNameForShardIndex(int index) {
        assertTrue(filenames.get(index).endsWith("/shardIndex/shardIndex-m-00001_1.rf"));
    }

    private RecordWriter<BulkIngestKey,Value> createWriter(MultiRFileOutputFormatter formatter, Configuration conf) throws IOException, InterruptedException {
        TaskAttemptContext context = new TaskAttemptContextImpl(conf, new TaskAttemptID(new TaskID(new JobID(JOB_ID, 1), TaskType.MAP, 1), 1));
        return formatter.getRecordWriter(context);
    }

    private RecordWriter<BulkIngestKey,Value> createWriter(MultiRFileOutputFormatter formatter, TaskAttemptContext context)
                    throws IOException, InterruptedException {
        return formatter.getRecordWriter(context);
    }

    private void assertFileNameForShard(int index, String prefix, int shardId) {
        assertTrue(filenames.get(index).endsWith("/shard/" + prefix + "-m-00001_" + shardId + ".rf"));
    }

    private void writeShardEntry(RecordWriter<BulkIngestKey,Value> writer, int shardId) throws IOException, InterruptedException {
        writer.write(new BulkIngestKey(new Text(TableName.SHARD), new Key("20100101_" + shardId, "bla", "bla")), new Value(new byte[0]));
    }

    private void assertNumFileNames(int expectedNumFiles) {
        assertEquals(expectedNumFiles, filenames.size(), filenames.toString());
    }
}
