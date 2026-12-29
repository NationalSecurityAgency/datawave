package datawave;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.SortedSet;
import java.util.TreeSet;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.client.AccumuloSecurityException;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.TableExistsException;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.client.admin.NewTableConfiguration;
import org.apache.accumulo.core.client.admin.TabletAvailability;
import org.apache.accumulo.core.client.security.tokens.PasswordToken;
import org.apache.accumulo.core.conf.SiteConfiguration;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.minicluster.MiniAccumuloCluster;
import org.apache.accumulo.minicluster.MiniAccumuloConfig;
import org.apache.accumulo.server.ServerContext;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TabletExtentCheckerTest {

    private static final String TABLE_NAME = "testTable";

    /**
     * Tablet extents: (null,2500], (2500,4000], (4000,7000], (7000,null)
     */
    private static final String[] FOUR_TABLET_SPLITS = {"2500", "4000", "7000"};

    /**
     * Tablet extents: (null,1000], (1000,1500], (1500,2000], (2000,2500], (2500,3000], (3000,4000], (4000,5500], (5500,6500], (6500,7000], (7000,7500],
     * (7500,8500], (8500,9000], (9000,null)
     */
    private static final String[] MANY_TABLET_SPLITS = {"1000", "1500", "2000", "2500", "3000", "4000", "5500", "6500", "7000", "7500", "8500", "9000"};

    @TempDir
    private static Path tempDir;
    private static MiniAccumuloCluster mac;

    private AccumuloClient client;

    private final List<Pair<Text,Text>> expectedExtents = new ArrayList<>();
    private final TabletExtentChecker.Opts opts = new MiniClusterOpts();

    @BeforeAll
    static void beforeAll() throws IOException, InterruptedException {
        MiniAccumuloConfig config = new MiniAccumuloConfig(tempDir.resolve("mac").toFile(), "secret");
        // Have idle compactors check for new jobs frequently, rather than backing off, so that tests do not spend most of their time waiting on compactions.
        config.setSiteConfig(Map.of("compactor.wait.time.job.min", "100ms", "compactor.wait.time.job.max", "100ms"));
        mac = new MiniAccumuloCluster(config);
        mac.start();
    }

    @AfterAll
    static void afterAll() throws IOException {
        mac.close();
    }

    @BeforeEach
    void setUp() {
        opts.tableName = TABLE_NAME;
        client = mac.createAccumuloClient("root", new PasswordToken("secret"));
    }

    @AfterEach
    void tearDown() throws AccumuloException, TableNotFoundException, AccumuloSecurityException {
        if (client.tableOperations().exists(TABLE_NAME)) {
            client.tableOperations().delete(TABLE_NAME);
        }
        client.close();
    }

    /**
     * Verifies that {@link TabletExtentChecker.CompactionFinder#findCompactableTablets(ServerContext)} returns a separate range for each tablet that requires
     * compaction when mergeExtents == false.
     */
    @Nested
    class MergeExtentsDisabledTests {

        @BeforeEach
        void setUp() throws Exception {
            createTableAndWriteData();
        }

        @Test
        void testAllSingleTabletsNeedCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);

            expectExtent(null, "2500");
            expectExtent("2500", "4000");
            expectExtent("4000", "7000");
            expectExtent("7000", null);
            assertResult();
        }

        @Test
        void testOnlyFirstTabletNeedsCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact("2500", null);

            expectExtent(null, "2500");
            assertResult();
        }

        @Test
        void testOnlyLastTabletNeedsCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact(null, "7000");

            expectExtent("7000", null);
            assertResult();
        }

        @Test
        void testNoTabletsNeedCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact(null, null);

            assertResult();
        }

        @Test
        void testOnlyFirstAndLastTabletsNeedCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact("2500", "7000");

            expectExtent(null, "2500");
            expectExtent("7000", null);
            assertResult();
        }

        @Test
        void testLastTwoTabletsNeedCompaction() throws Exception {
            addSplits("2500", "4000", "5500", "7000", "8500");
            compact(null, "7000");

            expectExtent("7000", "8500");
            expectExtent("8500", null);
            assertResult();
        }

        @Test
        void testMiddleTabletNeedsCompaction() throws Exception {
            addSplits("2500", "4000", "7000", "8000");
            compact(null, "4000");
            compact("7000", null);

            expectExtent("4000", "7000");
            assertResult();
        }

        @Test
        void testMultipleInnerCompactionRanges() throws Exception {
            addSplits(MANY_TABLET_SPLITS);
            // Leaves three separate series of tablets that require compaction: (1000,2500], (3000,6500], and (7000,8500].
            compact(null, "1000");
            compact("2500", "3000");
            compact("6500", "7000");
            compact("8500", null);

            expectExtent("1000", "1500");
            expectExtent("1500", "2000");
            expectExtent("2000", "2500");

            expectExtent("3000", "4000");
            expectExtent("4000", "5500");
            expectExtent("5500", "6500");

            expectExtent("7000", "7500");
            expectExtent("7500", "8500");

            assertResult();
        }

        /**
         * Tablets that require compaction are not returned if they are outside the begin/end range.
         */
        @Test
        void testCompactableTabletOutsideInputRange() throws Exception {
            addSplits(MANY_TABLET_SPLITS);
            compact("2000", null);

            givenBegin("2000");
            assertResult();
        }

        /**
         * A begin/end range inside a single tablet returns that tablet's full extent.
         */
        @Test
        void testInputInCompactableTabletRange() throws Exception {
            addSplits(MANY_TABLET_SPLITS);
            compact(null, "1000");
            compact("1500", null);

            givenBegin("1000");
            givenEnd("1250");
            expectExtent("1000", "1500");
            assertResult();
        }

        /**
         * No tablets require compaction after {@link TabletExtentChecker.CompactionFinder#run()} compacts them.
         */
        @Test
        void testCompactionParameter() throws Exception {
            addSplits(MANY_TABLET_SPLITS);

            assertCompactedResult();
        }

        /**
         * The files of a tablet created by a merge are fenced to the extents of the merged tablets, but may still contain data outside its extent.
         */
        @Test
        void testMergedTabletWithFencedFilesNeedsCompaction() throws Exception {
            addSplits("2500", "5000");
            // Tablet extents after the merge: (null,5000], (5000,null)
            client.tableOperations().merge(TABLE_NAME, null, new Text("5000"));
            compact("5000", null);

            expectExtent(null, "5000");
            assertResult();
        }
    }

    /**
     * Verifies that {@link TabletExtentChecker.CompactionFinder#findCompactableTablets(ServerContext)} returns a single range for neighboring tablets that
     * require compaction when mergeExtents == true.
     */
    @Nested
    class MergeExtentsEnabledTests {

        @BeforeEach
        void setUp() throws Exception {
            opts.mergeExtents = true;
            createTableAndWriteData();
        }

        @Test
        void testAllTabletsNeedCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);

            expectExtent(null, null);
            assertResult();
        }

        @Test
        void testOnlyFirstTabletNeedsCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact("2500", null);

            expectExtent(null, "2500");
            assertResult();
        }

        @Test
        void testOnlyLastTabletNeedsCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact(null, "7000");

            expectExtent("7000", null);
            assertResult();
        }

        @Test
        void testNoTabletsNeedCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact(null, null);

            assertResult();
        }

        @Test
        void testOnlyFirstAndLastTabletsNeedCompaction() throws Exception {
            addSplits(FOUR_TABLET_SPLITS);
            compact("2500", "7000");

            expectExtent(null, "2500");
            expectExtent("7000", null);
            assertResult();
        }

        @Test
        void testLastTwoTabletsNeedCompaction() throws Exception {
            addSplits("2500", "4000", "5500", "7000", "8500");
            compact(null, "7000");

            expectExtent("7000", null);
            assertResult();
        }

        @Test
        void testMiddleTabletNeedsCompaction() throws Exception {
            addSplits("2500", "4000", "7000", "8000");
            compact(null, "4000");
            compact("7000", null);

            expectExtent("4000", "7000");
            assertResult();
        }

        @Test
        void testMultipleInnerCompactionRanges() throws Exception {
            addSplits(MANY_TABLET_SPLITS);
            // Leaves three separate series of tablets that require compaction: (1000,2500], (3000,6500], and (7000,8500].
            compact(null, "1000");
            compact("2500", "3000");
            compact("6500", "7000");
            compact("8500", null);

            expectExtent("1000", "2500");
            expectExtent("3000", "6500");
            expectExtent("7000", "8500");
            assertResult();
        }

        /**
         * Tablets that require compaction are not returned if they are outside the begin/end range.
         */
        @Test
        void testCompactableTabletOutsideInputRange() throws Exception {
            addSplits(MANY_TABLET_SPLITS);
            compact("2000", null);

            givenBegin("2000");
            assertResult();
        }

        /**
         * A begin/end range inside a single tablet returns that tablet's full extent.
         */
        @Test
        void testInputInCompactableTabletRange() throws Exception {
            addSplits(MANY_TABLET_SPLITS);
            compact(null, "1000");
            compact("1500", null);

            givenBegin("1000");
            givenEnd("1250");
            expectExtent("1000", "1500");
            assertResult();
        }

        /**
         * No tablets require compaction after {@link TabletExtentChecker.CompactionFinder#run()} compacts them.
         */
        @Test
        void testCompactionParameter() throws Exception {
            addSplits(MANY_TABLET_SPLITS);

            assertCompactedResult();
        }
    }

    /**
     * Contains test methods that verify the output of {@link TabletExtentChecker.CompactionFinder#run()} with and without the quiet option.
     */
    @Nested
    class QuietTests {

        /**
         * Verify that the quiet option is off by default, and is enabled by both of its flags.
         */
        @Test
        void testParsingQuietOption() {
            assertFalse(parseArgs("-t", TABLE_NAME).quiet);
            assertTrue(parseArgs("-t", TABLE_NAME, "-q").quiet);
            assertTrue(parseArgs("-t", TABLE_NAME, "--quiet").quiet);
        }

        /**
         * Verify that when quiet == false, debug info and the recommended compactions are printed.
         */
        @Test
        void testQuietDisabled() throws Exception {
            createTableAndWriteData();
            addSplits("5000");
            opts.debug = true;

            String output = captureRunOutput();
            assertTrue(output.contains("First row: 0000"), output);
            assertTrue(output.contains("compact -t testTable -e 5000"), output);
            assertTrue(output.contains("compact -t testTable -b 5000"), output);
        }

        /**
         * Verify that when quiet == true, neither debug info nor the recommended compactions are printed.
         */
        @Test
        void testQuietSuppressesRecommendationsAndDebugInfo() throws Exception {
            createTableAndWriteData();
            addSplits("5000");
            opts.debug = true;
            opts.quiet = true;

            assertEquals("", captureRunOutput());
        }

        /**
         * Verify that when quiet == true, nothing is printed when no tablets require compaction.
         */
        @Test
        void testQuietSuppressesNoCandidatesMessage() throws Exception {
            createTableAndWriteData();
            opts.quiet = true;

            assertEquals("", captureRunOutput());
        }

        /**
         * Verify that when quiet == true and compactTablets == true, the tablets are still compacted, and nothing is printed.
         */
        @Test
        void testQuietStillCompactsTablets() throws Exception {
            createTableAndWriteData();
            addSplits("5000");
            opts.compactTablets = true;
            opts.quiet = true;

            assertEquals(2, findCompactableTablets().size());
            assertEquals("", captureRunOutput());
            assertTrue(findCompactableTablets().isEmpty());
        }

        private TabletExtentChecker.Opts parseArgs(String... args) {
            TabletExtentChecker.Opts parsed = new TabletExtentChecker.Opts();
            parsed.parseArgs(TabletExtentChecker.class.getName(), args);
            return parsed;
        }

        private String captureRunOutput() throws Exception {
            PrintStream original = System.out;
            ByteArrayOutputStream output = new ByteArrayOutputStream();
            System.setOut(new PrintStream(output, true));
            try {
                new TabletExtentChecker.CompactionFinder(opts).run();
            } finally {
                System.setOut(original);
            }
            return output.toString();
        }
    }

    private void createTableAndWriteData() throws AccumuloException, TableExistsException, AccumuloSecurityException, TableNotFoundException {
        // Host tablets immediately so that the first write does not have to wait for on-demand hosting.
        client.tableOperations().create(TABLE_NAME, new NewTableConfiguration().withInitialTabletAvailability(TabletAvailability.HOSTED));

        try (BatchWriter writer = client.createBatchWriter(TABLE_NAME)) {
            for (int i = 0; i < 10000; i += 250) {
                String row = String.format("%04d", i);
                Mutation m = new Mutation(row);
                m.put("cf", "cq", "v");
                writer.addMutation(m);
            }
        }
        client.tableOperations().flush(TABLE_NAME);
    }

    private void addSplits(String... splits) throws TableNotFoundException, AccumuloException, AccumuloSecurityException {
        SortedSet<Text> set = new TreeSet<>();
        Arrays.stream(splits).map(Text::new).forEach(set::add);
        client.tableOperations().addSplits(TABLE_NAME, set);
    }

    private void compact(String start, String end) throws TableNotFoundException, AccumuloException, AccumuloSecurityException {
        client.tableOperations().compact(TABLE_NAME, getText(start), getText(end), true, true);
    }

    private Text getText(String arg) {
        return (arg == null) ? null : new Text(arg);
    }

    private void expectExtent(String start, String end) {
        expectedExtents.add(Pair.of(getText(start), getText(end)));
    }

    private void givenBegin(String begin) {
        opts.beginRow = getText(begin);
    }

    private void givenEnd(String end) {
        opts.endRow = getText(end);
    }

    private List<Pair<Text,Text>> findCompactableTablets() throws AccumuloException, TableNotFoundException, IOException {
        try (ServerContext context = new ServerContext(opts.getSiteConfiguration())) {
            return new TabletExtentChecker.CompactionFinder(opts).findCompactableTablets(context);
        }
    }

    private void assertResult() throws AccumuloException, TableNotFoundException, IOException {
        assertEquals(expectedExtents, findCompactableTablets());
    }

    private void assertCompactedResult() throws AccumuloException, TableNotFoundException, AccumuloSecurityException, IOException {
        opts.compactTablets = true;
        // Do not print output to the console.
        opts.quiet = true;

        assertFalse(findCompactableTablets().isEmpty());
        new TabletExtentChecker.CompactionFinder(opts).run();
        assertTrue(findCompactableTablets().isEmpty());
    }

    /**
     * Options that use the site configuration of the mini cluster instead of looking for an accumulo.properties file on the classpath.
     */
    private static class MiniClusterOpts extends TabletExtentChecker.Opts {
        @Override
        public synchronized SiteConfiguration getSiteConfiguration() {
            return SiteConfiguration.fromFile(tempDir.resolve("mac/conf/accumulo.properties").toFile()).build();
        }
    }

}
