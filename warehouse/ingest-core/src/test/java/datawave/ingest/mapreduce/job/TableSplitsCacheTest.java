package datawave.ingest.mapreduce.job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.BufferedReader;
import java.io.File;
import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.Method;
import java.net.URI;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.accumulo.core.fate.zookeeper.ZooCache;
import org.apache.commons.codec.binary.Base64;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapred.JobConf;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.apache.zookeeper.ZooKeeper;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

import datawave.ingest.data.config.ingest.AccumuloHelper;
import datawave.ingest.util.ShardLocationTrieMap;
import datawave.webservice.query.data.ObjectSizeOf;

public class TableSplitsCacheTest {

    public static final String PASSWORD = "passw0rd";
    public static final String HOST_NAME = "localhost";
    public static final String USER_NAME = "staff";
    protected static final Logger logger = Logger.getLogger(TableSplitsCacheTest.class);
    protected static Level testDriverLevel;
    protected static Level uutLevel;
    protected static Level zooCacheLevel;
    protected static Level zooKeeperLevel;

    protected static long FILE_STATUS_LENGTH = 1000l;
    protected static boolean FILE_STATUS_IS_DIRECTORY = true;
    protected static int FILE_STATUS_REPLICATION = 3;
    protected static long FILE_STATUS_BLOCK_SIZE = 1024l;
    protected static long FILE_STATUS_MODIFICATION_TIME;
    protected static long FILE_STATUS_ACCESS_TIME;
    protected static String FILE_STATUS_USER;
    protected static String FILE_STATUS_GROUP;

    public static class WrappedLocalFileSystem extends RawLocalFileSystem {

        @Override
        public FileStatus getFileStatus(Path f) throws IOException {

            String path = f.toString();
            if (new File(path).exists()) {
                return new FileStatus(TableSplitsCacheTest.FILE_STATUS_LENGTH, TableSplitsCacheTest.FILE_STATUS_IS_DIRECTORY,
                                TableSplitsCacheTest.FILE_STATUS_REPLICATION, TableSplitsCacheTest.FILE_STATUS_BLOCK_SIZE,
                                TableSplitsCacheTest.FILE_STATUS_MODIFICATION_TIME, TableSplitsCacheTest.FILE_STATUS_ACCESS_TIME, null,
                                TableSplitsCacheTest.FILE_STATUS_USER, TableSplitsCacheTest.FILE_STATUS_GROUP, f);
            } else {
                return null;
            }

        }

        @Override
        public void setConf(Configuration conf) {

            TableSplitsCacheTest.logger.debug("TableSplitsCacheTest.WrappedDistributedFileSystem.setConfig called....");

            super.setConf(conf);
        }

        @Override
        protected int getDefaultPort() {
            return 8080;
        }

        @Override
        public URI getUri() {

            return URI.create("file:///localhost");

        }

        @Override
        public void initialize(URI uri, Configuration conf) throws IOException {

            TableSplitsCacheTest.logger.debug("TableSplitsCacheTest.WrappedDistributedFileSystem.initialize called....");
            super.initialize(uri, conf);
        }

        @Override
        public void close() throws IOException {

            TableSplitsCacheTest.logger.debug("TableSplitsCacheTest.WrappedDistributedFileSystem.close called....");

            try {
                super.close();
            } catch (Throwable t) {
                TableSplitsCacheTest.logger.debug(String.format(
                                "DistributedFileSystem handled base class excpetion: %s with messge %s (caused by the missing DfsClient instance...)",
                                t.getClass().getName(), t.getMessage()));
            }
        }
    }

    protected void createMockFileSystem() throws Exception {

        FileSystem fs = new TableSplitsCacheTest.WrappedLocalFileSystem();

        configuration.put(FileSystem.FS_DEFAULT_NAME_KEY, "file:///localhost");

        // Lifted from DfsMonitorTest
        configuration.put("fs.file.impl", TableSplitsCacheTest.WrappedLocalFileSystem.class.getName());
        configuration.put("fs.automatic.close", "false");
        configuration.put(MRJobConfig.CACHE_FILES, ".");

        Configuration conf = (Configuration) createJobConf();
        fs.setConf(conf);
        fs.initialize(URI.create("file:///localhost"), conf);

        addFileSystemForTesting(FileSystem.getDefaultUri(conf), conf, fs);

    }

    @BeforeEach
    public void setup() throws Exception {

        configuration.clear();
        configuration.put(TableSplitsCache.REFRESH_SPLITS, "false");
        testDriverLevel = logger.getLevel();
        logger.setLevel(Level.ALL);

        Logger uutLog = Logger.getLogger(TableSplitsCache.class);
        uutLevel = uutLog.getLevel();
        uutLog.setLevel(Level.ALL);

        Logger zcLog = Logger.getLogger(ZooCache.class);
        zooCacheLevel = zcLog.getLevel();
        zcLog.setLevel(Level.ALL);

        Logger zkLog = Logger.getLogger(ZooKeeper.class);
        zooKeeperLevel = zkLog.getLevel();
        zkLog.setLevel(Level.ALL);

        createMockFileSystem();

        TableSplitsCacheTest.FILE_STATUS_MODIFICATION_TIME = TableSplitsCacheTest.FILE_STATUS_ACCESS_TIME = 0l;

        TableSplitsCacheTest.FILE_STATUS_USER = TableSplitsCacheTest.USER_NAME;
        TableSplitsCacheTest.FILE_STATUS_GROUP = TableSplitsCacheTest.USER_NAME;
    }

    public void setSplitsCacheDir() {
        URL url = TableSplitsCacheTest.class.getResource("/datawave/ingest/mapreduce/job/all-splits.txt");
        assertNotNull(url, "TableSplitsCacheTest#setup failed to load test cache directory.");
        configuration.put(TableSplitsCache.SPLITS_CACHE_DIR, url.getPath().substring(0, url.getPath().lastIndexOf(Path.SEPARATOR)));
    }

    public void setSplitsCacheDir(String splitsCacheDir) {
        configuration.put(TableSplitsCache.SPLITS_CACHE_DIR, splitsCacheDir);
    }

    @AfterEach
    public void teardown() {

        logger.setLevel(testDriverLevel);
        Logger.getLogger(TableSplitsCache.class).setLevel(uutLevel);
        Logger.getLogger(ZooCache.class).setLevel(zooCacheLevel);
        Logger.getLogger(ZooKeeper.class).setLevel(zooKeeperLevel);
        TableSplitsCache.clear();

    }

    @AfterAll
    public static void teardownClass() throws Exception {

        addFileSystemForTesting(URI.create("file:///localhost"), null, null);
    }

    private static void addFileSystemForTesting(URI uri, Configuration conf, FileSystem fs) throws Exception {
        Method method = FileSystem.class.getDeclaredMethod("addFileSystemForTesting", URI.class, Configuration.class, FileSystem.class);
        method.setAccessible(true);
        method.invoke(null, uri, conf, fs);
    }

    protected Map<String,String> configuration = new HashMap<>();

    protected void setupConfiguration() {

        configuration.put(AccumuloHelper.USERNAME, USER_NAME);
        configuration.put(AccumuloHelper.INSTANCE_NAME, HOST_NAME);
        configuration.put(AccumuloHelper.PASSWORD, Base64.encodeBase64String(PASSWORD.getBytes()));
        configuration.put(AccumuloHelper.ZOOKEEPERS, HOST_NAME);
        configuration.put(FileSystem.FS_DEFAULT_NAME_KEY, "file:///");

        TableSplitsCacheTest.FILE_STATUS_MODIFICATION_TIME = Long.MAX_VALUE;
        TableSplitsCacheTest.FILE_STATUS_ACCESS_TIME = 0l;

    }

    protected JobConf createJobConf() {
        JobConf conf = new JobConf(false);
        configuration.forEach(conf::set);
        return conf;
    }

    @Test
    public void testCtorWithNullArgument() {
        logger.info("testCtorWithNullArgument called...");
        setSplitsCacheDir();

        try {

            assertThrows(IllegalArgumentException.class, () -> TableSplitsCache.getCurrentCache(null));

        } finally {

            logger.info("testCtorWithNullArgument completed.");
        }
    }

    @Test
    public void testCtorWithValidArgument() throws IOException {
        logger.info("testCtorWithValidArgument called...");
        setSplitsCacheDir();

        try {

            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());

            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");

        } finally {
            logger.info("testCtorWithValidArgument completed.");
        }
    }

    @Test
    public void testGetSplitsNoFile() throws IOException {
        logger.info("testGetSplitsNoFile called...");
        setupConfiguration();

        try {
            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());
            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");
            assertThrows(IOException.class, uut::getSplits);
        } finally {

            logger.info("testGetSplitsNoFile completed.");
        }
    }

    @Test
    public void testUpdateNoFile() throws IOException {
        logger.info("testUpdateNoFile called...");
        setupConfiguration();
        setSplitsCacheDir(String.format("/random/dir%s/must/not/exist", (int) (Math.random() * 100) + 1));
        try {
            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());
            uut.update();
            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");
            assertThrows(IOException.class, uut::getSplits);
        } finally {

            logger.info("testUpdateNoFile completed.");
        }

    }

    @Test
    public void testGetFileStatus() {
        logger.info("testGetFileStatus called...");
        setSplitsCacheDir();
        setupConfiguration();
        try {
            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());
            FileStatus fileStatus = uut.getFileStatus();
            assertNotNull(fileStatus, "FileStatus");
        } finally {

            logger.info("testGetFileStatus completed.");
        }

    }

    @Test
    public void testGetSplitsNoArgument() throws IOException {
        logger.info("testGetSplitsNoArgument called...");
        setSplitsCacheDir();
        setupConfiguration();

        try {

            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());

            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");

            Map<Integer,List<Text>> resultsSet = uut.getSplits();

            assertNotNull(resultsSet, "TableSplitsCache#getSplits() failed created a map of tables and their splits");
            assertFalse(resultsSet.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated map of tables and their splits");
            assertEquals(3, resultsSet.size(), "TableSplitsCache#getSplits() incorrectly populated map of tables and their splits");

            List<Text> listings = new ArrayList(resultsSet.get(uut.getTableCacheId("shard")));
            assertNotNull(listings, "TableSplitsCache#getSplits() failed to a list of splits");
            assertFalse(listings.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");
            assertEquals(5, listings.size(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");

            listings = new ArrayList(resultsSet.get(uut.getTableCacheId("shard1")));
            assertNotNull(listings, "TableSplitsCache#getSplits() failed to a list of splits");
            assertFalse(listings.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");
            assertEquals(1, listings.size(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");

        } finally {

            logger.info("testGetSplitsNoArgument completed.");
        }
    }

    @Test
    public void testGetSplitsWithArgumentThatMatches() throws IOException {
        logger.info("testGetSplitsWithArgumentThatMatches called...");
        setSplitsCacheDir();
        setupConfiguration();

        try {

            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());

            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");

            List<Text> resultsSet = uut.getSplits().get(uut.getTableCacheId("shard"));

            assertNotNull(resultsSet, "TableSplitsCache#getSplits() failed to a list of splits");
            assertFalse(resultsSet.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");
            assertEquals(5, resultsSet.size(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");
        } finally {

            logger.info("testGetSplitsWithArgumentThatMatches completed.");
        }
    }

    @Test
    public void testGetSplitsWithArgumentThatDoesNotMatch() throws IOException {
        logger.info("testGetSplitsWithArgumentThatDoesNotMatch called...");
        setSplitsCacheDir();
        setupConfiguration();

        try {

            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());

            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");

            List<Text> resultsSet = uut.getSplits("bad-table");

            assertNotNull(resultsSet, "TableSplitsCache#getSplits() failed to a list of splits");
            assertTrue(resultsSet.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");

        } finally {

            logger.info("testGetSplitsWithArgumentThatDoesNotMatch completed.");
        }
    }

    @Test
    public void testGetSplitsTrimByPassed() throws IOException {
        logger.info("testGetSplitsTrimByPassed called...");
        setSplitsCacheDir();
        setupConfiguration();

        try {

            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());
            uut.getSplits();

            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");

            List<Text> resultsSet = uut.getSplits("shard", Integer.MAX_VALUE);

            assertNotNull(resultsSet, "TableSplitsCache#getSplits() failed to a list of splits");
            assertFalse(resultsSet.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");
            assertEquals(5, resultsSet.size(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");

        } finally {

            logger.info("testGetSplitsTrimByPassed completed.");
        }
    }

    @Test
    public void testGetSplitsTrimmed() throws IOException {
        logger.info("testGetSplitsTrimmed called...");
        setSplitsCacheDir();
        setupConfiguration();

        try {

            TableSplitsCache uut = TableSplitsCache.getCurrentCache(createJobConf());
            uut.getSplits();
            assertNotNull(uut, "TableSplitsCache constructor failed to construct an instance.");

            List<Text> resultsSet = uut.getSplits("shard", 2);

            assertNotNull(resultsSet, "TableSplitsCache#getSplits() failed to a list of splits");
            assertFalse(resultsSet.isEmpty(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");
            assertEquals(2, resultsSet.size(), "TableSplitsCache#getSplits() incorrectly populated the list of splits");

        } finally {

            logger.info("testGetSplitsTrimmed completed.");
        }
    }

    @Test
    public void testTrimTableSplits() {
        setSplitsCacheDir();
        int reducers = 487;
        int numsplits = 195365;
        // generate the initial splits
        List<Text> splits = new ArrayList<>(numsplits);
        for (int i = 0; i < numsplits; i++) {
            splits.add(new Text(Integer.toString(i)));
        }
        List<Text> newSplits = TableSplitsCache.trimSplits(splits, reducers - 1);
        assertEquals((reducers - 1), newSplits.size(), "split count");
        assertEquals(401, Integer.parseInt(newSplits.get(0).toString()), "first split");
        assertEquals(402, numsplits - Integer.parseInt(newSplits.get(newSplits.size() - 1).toString()), "num splits - last split");
        int lastsplit = 0;
        for (int i = 0; i < newSplits.size(); i++) {
            int split = Integer.parseInt(newSplits.get(i).toString());
            assertTrue((split - lastsplit) >= 401, "split size");
            assertTrue((split - lastsplit) <= 402, "split size");
            lastsplit = split;
        }
    }

    @Test
    public void testLocs() throws IOException {
        setSplitsCacheDir();
        TableSplitsCache splitsCache = TableSplitsCache.getCurrentCache(createJobConf());
        splitsCache.getSplitsAndLocation();
        assertEquals(5, splitsCache.getSplitsAndLocationByTable("shard").size());
        assertEquals(1, splitsCache.getSplitsAndLocationByTable("shard1").size());
        assertEquals(0, splitsCache.getSplitsAndLocationByTable("someOtherTable").size());

    }

    @Test
    public void testCurrentSplitsPerTableUsesTableNames() {
        setSplitsCacheDir();
        TableSplitsCache splitsCache = TableSplitsCache.getCurrentCache(createJobConf());

        Map<String,Integer> splitCounts = splitsCache.getCurrentSplitsPerTable();

        assertEquals(5, splitCounts.get("shard"));
        assertEquals(1, splitCounts.get("shard1"));
        assertFalse(splitCounts.containsKey("1")); // no tableIds
    }

    @Test
    public void testHeaderReadClearsStaleTableIds() throws IOException {
        TableSplitsCache splitsCache = TableSplitsCache.getCurrentCache(createJobConf());
        String encodedSplit = Base64.encodeBase64String("split".getBytes(StandardCharsets.UTF_8));

        StringBuilder fileContent = new StringBuilder();
        fileContent.append("tableIds:oldTable=0,newTable=1,\n");
        fileContent.append("0\t").append(encodedSplit).append("\n");

        splitsCache.readCache(new BufferedReader(new StringReader(fileContent.toString())));
        assertEquals(0, splitsCache.getTableCacheId("oldTable"));

        fileContent = new StringBuilder();
        fileContent.append("tableIds:newTable=0,\n");

        splitsCache.readCache(new BufferedReader(new StringReader(fileContent.toString())));
        assertNull(splitsCache.getTableCacheId("oldTable"));
        assertEquals(0, splitsCache.getTableCacheId("newTable"));
    }

    @Test
    public void testSplitDeviationUsesTableNames() throws IOException {
        setSplitsCacheDir();
        configuration.put(TableSplitsCache.MAX_SPLIT_DECREASE, "0");
        TableSplitsCache splitsCache = TableSplitsCache.getCurrentCache(createJobConf());

        Map<String,Integer> splitCounts = Map.of("shard", 5, "shard1", 1);
        Map<String,Integer> reducedCounts = Map.of("shard", 0, "shard1", 1);
        // Table names are shuffled and shard went up by 1 split which should be good
        Map<String,Integer> shuffledTableCounts = Map.of("oldshard", 1, "newshard", 20, "shard", 6, "shard2", 2);

        assertFalse(splitsCache.exceedsMaxSplitsDeviation(splitCounts, splitCounts)); // no change
        assertTrue(splitsCache.exceedsMaxSplitsDeviation(reducedCounts, splitCounts)); // reduced splits
        assertFalse(splitsCache.exceedsMaxSplitsDeviation(shuffledTableCounts, splitCounts)); // no reduction and table names shuffled
    }

    @Disabled
    @Test
    public void testTrieSize() {
        Map<Text,String> map = new HashMap<>();
        fillMap(map);
        System.out.println("Hashmap size: " + ObjectSizeOf.Sizer.getObjectSize(map));
        map = new ShardLocationTrieMap<>();
        fillMap(map);
        System.out.println("Triemap size: " + ObjectSizeOf.Sizer.getObjectSize(map));
    }

    private void fillMap(Map<Text,String> map) {
        List<String> tservers = getTservers();
        Calendar c = Calendar.getInstance();
        c.set(Calendar.YEAR, 1980);
        c.set(Calendar.MONTH, 0);
        c.set(Calendar.DATE, 1);
        SimpleDateFormat format = new SimpleDateFormat("yyyyMMdd");
        String date = format.format(c.getTime());
        int tserver = 0;
        while (date.compareTo("2025") < 0) {
            for (int shard = 0; shard < 1000; shard++) {
                String row = date + '_' + shard;
                String location = tservers.get(tserver);
                tserver = (tserver + 1) % tservers.size();
                map.put(new Text(row), location);
            }
            c.add(Calendar.DATE, 1);
            date = format.format(c.getTime());
        }
    }

    private List<String> getTservers() {
        List<String> tservers = new ArrayList<>();
        for (int row = 200; row < 250; row++) {
            for (int node = 0; node < 40; node++) {
                for (int port = 1000; port < 1005; port++) {
                    tservers.add("r" + row + "n" + node + ":" + port);
                }
            }
        }
        return tservers;
    }

}
