package datawave.query.jexl.lookups;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.ignoreStubs;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.io.File;
import java.text.SimpleDateFormat;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.BatchWriterConfig;
import org.apache.accumulo.core.client.ScannerBase.ConsistencyLevel;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.minicluster.MiniAccumuloCluster;
import org.apache.accumulo.minicluster.MiniAccumuloConfig;
import org.apache.commons.io.FileUtils;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import datawave.microservice.query.QueryImpl;
import datawave.query.config.ShardQueryConfiguration;
import datawave.query.iterator.SortedListKeyValueIterator;
import datawave.query.jexl.LiteralRange;
import datawave.query.scanner.LocalBatchScanner;
import datawave.query.tables.ScannerFactory;
import datawave.table.constants.TableName;
import datawave.util.time.DateHelper;

public class BoundedRangeIndexLookupTest {

    @TempDir
    static File temporaryFolder;

    private static final String PASSWORD = "password";

    private static final String shard = "2024070";
    private static final Set<String> fields = Set.of("FIELD_A", "FIELD_B", "FIELD_C", "FIELD_D", "FIELD_E");
    private static final Set<String> datatypes = Set.of("datatype-a", "datatype-b", "datatype-c", "datatype-d", "datatype-e");

    private static MiniAccumuloCluster cluster;
    private static AccumuloClient client;
    private ExecutorService executorService;

    private ShardQueryConfiguration config;
    private ScannerFactory scannerFactory;

    private final SortedSet<String> expected = new TreeSet<>();

    // variables for large row test
    private BoundedRangeIndexLookup largeLookup;
    private ShardQueryConfiguration largeConfig;
    private ScannerFactory largeScannerFactory;

    private ScanMonitor monitor;

    @BeforeAll
    public static void setupClass() throws Exception {
        // Setup Mini Accumulo Logging
        File baseDir = new File(System.getProperty("user.dir") + "/target/mini-tests");
        assertTrue(baseDir.mkdirs() || baseDir.isDirectory());
        File testDir = new File(baseDir, BoundedRangeIndexLookupTest.class.getName());
        FileUtils.deleteQuietly(testDir);
        assertTrue(testDir.mkdir());

        MiniAccumuloConfig config = new MiniAccumuloConfig(testDir, PASSWORD).setJDWPEnabled(true);
        config.setZooKeeperPort(0);
        HashMap<String,String> site = new HashMap<>();
        config.setSiteConfig(site);
        cluster = new MiniAccumuloCluster(config);
        cluster.start();
        client = Accumulo.newClient().from(cluster.getClientProperties()).build();
        writeData();
    }

    @AfterAll
    public static void tearDownClass() throws Exception {
        client.close();
        cluster.stop();
    }

    @BeforeEach
    public void setup() {
        scannerFactory = new ScannerFactory(client);

        config = new ShardQueryConfiguration();
        config.setClient(client);

        executorService = Executors.newFixedThreadPool(5);

        expected.clear();

        // large lookup
        largeConfig = new ShardQueryConfiguration();
        largeScannerFactory = mock(ScannerFactory.class);

        monitor = ScanMonitor.of(25_000, "test", null);
    }

    @AfterEach
    public void teardown() {
        executorService.shutdownNow();
        monitor.close();
    }

    public static void writeData() throws Exception {
        client.tableOperations().create(TableName.SHARD_INDEX);

        int numTerms = 25;

        try (BatchWriter bw = client.createBatchWriter(TableName.SHARD_INDEX, new BatchWriterConfig())) {
            for (int i = 0; i < numTerms; i++) {
                Mutation m = new Mutation("value-" + i);
                for (String field : fields) {
                    for (int j = 0; j < 10; j++) {
                        for (String datatype : datatypes) {
                            for (int k = 0; k < 5; k++) {
                                m.put(field, shard + j + '_' + k + '\u0000' + datatype, new Value());
                            }
                        }
                    }
                }
                bw.addMutation(m);
            }
        }
        // flush the data so the Scan Server has something to try to read
        client.tableOperations().flush(TableName.SHARD_INDEX, null, null, true);
    }

    @Test
    public void testSingleDay_singleValue() {
        withDateRange("20240701", "20240701");
        withDatatypeFilter(Set.of("datatype-b"));
        withExpected(Set.of("value-1"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testSingleDay_multiValue() {
        withDateRange("20240701", "20240701");
        withExpected(Set.of("value-10", "value-12", "value-11", "value-14", "value-13", "value-16", "value-15", "value-18", "value-17", "value-19", "value-1",
                        "value-2"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-2");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testSingleDay_allValues() {
        withDateRange("20240701", "20240701");
        withExpected(createAllValues(1, 25));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-9");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testMultiDay_singleValue() {
        withDateRange("20240701", "20240703");
        withExpected(Set.of("value-1"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testMultiDay_multiValue() {
        withDateRange("20240701", "20240703");
        withExpected(Set.of("value-3", "value-4", "value-5"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-3", "value-5");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testMultiDay_allValues() {
        withDateRange("20240701", "20240703");
        withExpected(createAllValues(1, 25));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-9");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testAllDays_singleValue() {
        withDateRange("20240701", "20240709");
        withExpected(Set.of("value-1"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testAllDays_multiValue() {
        withDateRange("20240701", "20240709");
        withExpected(Set.of("value-21", "value-3", "value-2", "value-20", "value-23", "value-22", "value-24"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-2", "value-3");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testAllDays_allValues() {
        withDateRange("20240701", "20240709");
        withExpected(createAllValues(1, 25));

        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-9");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testInvalidDateRange() {
        withDateRange("20240808", "20240909");
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testInvalidBoundedRange() {
        withDateRange("20240701", "20240709");
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "abc", "def");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testInvalidField() {
        withDateRange("20240701", "20240709");
        BoundedRangeIndexLookup lookup = createLookup("FIELD_Z", "value-1", "value-1");
        test(lookup, "FIELD_Z");
    }

    @Test
    public void testInvalidDataTypeFilter() {
        withDateRange("20240701", "20240709");
        withDatatypeFilter(Set.of("datatype-z"));
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testWithNoBackingData() {
        withDateRange("20240701", "20240709");
        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "absent-lower", "absent-upper");
        test(lookup, "FIELD_A");
    }

    @Test
    public void testExecutionHints_expansionPoolSelectedOverIndexTable() {
        withDateRange("20240701", "20240701");
        withDatatypeFilter(Set.of("datatype-b"));
        withExpected(Set.of("value-1"));

        Map<String,String> expansionHints = new HashMap<>();
        expansionHints.put("scan_type", "expansion-pool-a");
        expansionHints.put("priority", "2");

        Map<String,String> indexHints = new HashMap<>();
        indexHints.put("scan_type", "index-a");
        indexHints.put("priority", "1");

        Map<String,Map<String,String>> tableHints = new HashMap<>();
        tableHints.put("expansion", expansionHints);
        tableHints.put("shardIndex", indexHints);
        config.setTableHints(tableHints);

        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");

        assertNotNull(lookup.builder);
        assertEquals(expansionHints, lookup.builder.getExecutionHints());
    }

    @Test
    public void testExecutionHints_indexTableNameSelectedWhenNoExpansionPoolExists() {
        withDateRange("20240701", "20240701");
        withDatatypeFilter(Set.of("datatype-b"));
        withExpected(Set.of("value-1"));

        Map<String,String> indexHints = new HashMap<>();
        indexHints.put("scan_type", "index-a");
        indexHints.put("priority", "1");

        Map<String,Map<String,String>> tableHints = new HashMap<>();
        tableHints.put("shardIndex", indexHints);
        config.setTableHints(tableHints);

        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");

        assertNotNull(lookup.builder);
        assertEquals(indexHints, lookup.builder.getExecutionHints());
    }

    @Test
    public void testConsistencyLevel() {
        withDateRange("20240701", "20240701");
        withDatatypeFilter(Set.of("datatype-b"));
        withExpected(Set.of("value-1"));

        Map<String,ConsistencyLevel> consistencyLevels = new HashMap<>();
        consistencyLevels.put("shardIndex", ConsistencyLevel.EVENTUAL);
        config.setTableConsistencyLevels(consistencyLevels);

        BoundedRangeIndexLookup lookup = createLookup("FIELD_A", "value-1", "value-1");
        test(lookup, "FIELD_A");

        assertNotNull(lookup.builder);
        assertEquals(ConsistencyLevel.EVENTUAL, lookup.builder.getConsistencyLevel());
    }

    private void test(BoundedRangeIndexLookup lookup, String field) {
        lookup.submit();

        IndexLookupMap lookupMap = lookup.lookup();

        if (expected.isEmpty()) {
            assertTrue(lookupMap.isEmpty());
        } else {
            assertFalse(lookupMap.isEmpty());
            Set<String> values = new HashSet<>(lookupMap.get(field));
            assertEquals(expected, values);
        }
    }

    private BoundedRangeIndexLookup createLookup(String field, String lower, String upper) {
        LiteralRange<?> range = new LiteralRange<>(lower, true, upper, true, field, LiteralRange.NodeOperand.AND);
        return createLookup(range);
    }

    private BoundedRangeIndexLookup createLookup(LiteralRange<?> range) {
        BoundedRangeIndexLookup lookup = new BoundedRangeIndexLookup(config, scannerFactory, range, executorService);
        lookup.setScanMonitor(monitor);
        return lookup;
    }

    private void withDateRange(String start, String end) {
        assertNotNull(config);
        config.setBeginDate(DateHelper.parse(start));
        config.setEndDate(DateHelper.parse(end));
    }

    private void withDatatypeFilter(Set<String> datatypes) {
        assertNotNull(config);
        config.setDatatypeFilter(datatypes);
    }

    private void withExpected(Set<String> expected) {
        assertTrue(this.expected.isEmpty(), "should only set expected values once per test");
        this.expected.addAll(expected);
    }

    private Set<String> createAllValues(int start, int stop) {
        Set<String> values = new HashSet<>();
        for (int i = start; i < stop; i++) {
            values.add("value-" + i);
        }
        return values;
    }

    @Disabled
    @Test
    public void largeRowInBoundedRangeTest() throws TableNotFoundException {
        ExecutorService s = Executors.newSingleThreadExecutor();
        Date begin = new Date();
        Date end = new Date();
        config.setBeginDate(begin);
        config.setEndDate(end);
        config.setNumQueryThreads(1);
        // defaults to 5000
        config.setMaxValueExpansionThreshold(1);
        SimpleDateFormat sdf = new SimpleDateFormat("YYYYMMdd");
        LiteralRange range = new LiteralRange("R", true, "S", false, "FOO", LiteralRange.NodeOperand.OR);
        largeLookup = new BoundedRangeIndexLookup(config, largeScannerFactory, range, s);
        // create index data to iterate over
        List<Map.Entry<Key,Value>> src = new ArrayList<>();
        for (int i = 0; i < 10000; i++) {
            src.add(new AbstractMap.SimpleImmutableEntry<>(new Key("R" + i, "FOO", sdf.format(begin) + "_1" + '\0' + "myDataType"), new Value()));
        }
        SortedListKeyValueIterator itr = new SortedListKeyValueIterator(src);
        LocalBatchScanner scanner = new LocalBatchScanner(itr, true);
        // add expects for the scanner factory
        doAnswer(invocation -> scanner).when(largeScannerFactory).newScanner(eq("shardIndex"), isA(Set.class), eq(1), isA(QueryImpl.class), eq("shardIndex"));
        doReturn(true).when(largeScannerFactory).close(scanner);
        largeLookup.submit();
        IndexLookupMap map = largeLookup.lookup();
        // verify we went over all the data even though the threshold was lower than this
        assertEquals(10001, scanner.getSeekCount()); // with new iterator this is initial seek + one seek per unique row in the range
        // this represents data collapsed and sent back to the client by the WholeRowIterator
        assertEquals(0, scanner.getNextCount()); // no next cals with seeking filter
        assertNotNull(map);
        if (map.containsKey("FOO")) {
            assertTrue(map.get("FOO").isThresholdExceeded());
        } else {
            assertTrue(map.isEmpty());
        }
        verify(largeScannerFactory, times(1)).newScanner(eq("shardIndex"), isA(Set.class), eq(1), isA(QueryImpl.class), eq("shardIndex"));
        verify(largeScannerFactory, times(1)).close(scanner);

        if (largeScannerFactory != null && mockingDetails(largeScannerFactory).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(largeScannerFactory));
        }
    }
}
