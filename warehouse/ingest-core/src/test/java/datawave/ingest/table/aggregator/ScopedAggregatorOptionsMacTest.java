package datawave.ingest.table.aggregator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.admin.TableOperations;
import org.apache.accumulo.core.client.security.tokens.PasswordToken;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.minicluster.MiniAccumuloCluster;
import org.apache.accumulo.minicluster.MiniAccumuloConfig;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import datawave.ingest.protobuf.Uid;
import datawave.iterators.TotalAggregatingIterator;
import datawave.test.framework.util.MacTestUtil;

/**
 * Each shard-index configuration is tested through minor and major compaction. Scans have no aggregator, so assertions check the persisted results.
 */
@Tag("IntegrationTest")
class ScopedAggregatorOptionsMacTest {
    private static final String TOTAL_AGGREGATING_ITERATOR = "19," + TotalAggregatingIterator.class.getName();
    private static final String GLOBAL_INDEX_UID_AGGREGATOR = GlobalIndexUidAggregator.class.getName();
    private static final String KEEP_COUNT_ONLY_UID_AGGREGATOR = KeepCountOnlyUidAggregator.class.getName();
    private static final String NO_UIDS_AGGREGATOR = KeepCountOnlyNoUidAggregator.class.getName();
    private static final String SHARD = "20200101_0\0test";

    @TempDir
    static Path clusterDirectory;

    private static MiniAccumuloCluster cluster;
    private static AccumuloClient client;

    @BeforeAll
    static void startCluster() throws Exception {
        MiniAccumuloConfig config = new MiniAccumuloConfig(clusterDirectory.toFile(), "password");
        config.setNumTservers(1);
        cluster = new MiniAccumuloCluster(config);
        cluster.start();
        client = cluster.createAccumuloClient("root", new PasswordToken("password"));
    }

    @AfterAll
    static void stopCluster() throws Exception {
        if (client != null) {
            client.close();
        }
        if (cluster != null) {
            cluster.stop();
        }
    }

    @Test
    void minorCompactionUsesDefaultLimit() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_defaults_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), false, 2, "a", "b");
    }

    @Test
    void minorCompactionDisablesUidRetentionAtZero() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_zero_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.*.maxUids", "0");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), true, 2);
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void minorCompactionDropsUidsAboveLimitOne() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_one_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.*.maxUids", "1");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), true, 2);
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void minorCompactionRetainsUidsAtLimitTwo() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_two_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.*.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), false, 2, "a", "b");
    }

    @Test
    void minorCompactionUsesFieldLimits() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_field_limits_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.*.maxUids", "0");
        options.put("table.iterator.minc.UIDAggregator.opt.UUID", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.UUID.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void minorCompactionSupportsDefaultAlias() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_default_alias_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.DEFAULT", KEEP_COUNT_ONLY_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.DEFAULT.maxUids", "0");
        options.put("table.iterator.minc.UIDAggregator.opt.UUID", KEEP_COUNT_ONLY_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.UUID.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void minorCompactionPreservesNoUidDefault() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_legacy_no_uids_minc";
        createTable(table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.minc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.*", NO_UIDS_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.UUID", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.minc.UIDAggregator.opt.options.UUID.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void majorCompactionUsesDefaultLimit() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_defaults_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), false, 2, "a", "b");
    }

    @Test
    void majorCompactionDisablesUidRetentionAtZero() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_zero_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.*.maxUids", "0");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), true, 2);
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void majorCompactionDropsUidsAboveLimitOne() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_one_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.*.maxUids", "1");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), true, 2);
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void majorCompactionRetainsUidsAtLimitTwo() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_two_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.*.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), false, 2, "a", "b");
    }

    @Test
    void majorCompactionUsesFieldLimits() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_field_limits_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.*", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.*.maxUids", "0");
        options.put("table.iterator.majc.UIDAggregator.opt.UUID", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.UUID.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void majorCompactionSupportsDefaultAlias() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_default_alias_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.DEFAULT", KEEP_COUNT_ONLY_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.DEFAULT.maxUids", "0");
        options.put("table.iterator.majc.UIDAggregator.opt.UUID", KEEP_COUNT_ONLY_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.UUID.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), true, 2);
    }

    @Test
    void majorCompactionPreservesNoUidDefault() throws Exception {
        TableOperations tops = client.tableOperations();
        String table = "shardIndex_legacy_no_uids_majc";
        createTable(table);

        // Write. Each input UID has COUNT=1.
        write(table, "term", "UUID", "a", "b");
        write(table, "term", "NAME", "a", "b");

        // Persist the raw values before installing the major-compaction aggregator.
        MacTestUtil.flushTable(tops, table);

        // Configure.
        Map<String,String> options = new HashMap<>();
        options.put("table.iterator.majc.UIDAggregator", TOTAL_AGGREGATING_ITERATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.*", NO_UIDS_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.UUID", GLOBAL_INDEX_UID_AGGREGATOR);
        options.put("table.iterator.majc.UIDAggregator.opt.options.UUID.maxUids", "2");
        MacTestUtil.addPropertiesAndWait(tops, table, options);

        // Compact.
        MacTestUtil.compactTable(tops, table);

        // Scan the persisted results without aggregation.
        Map<String,Uid.List> results = scan(table);

        // Verify IGNORE, COUNT, and retained UIDs for each field.
        assertEquals(Set.of("UUID", "NAME"), results.keySet());
        assertUids(results.get("UUID"), false, 2, "a", "b");
        assertUids(results.get("NAME"), true, 2);
    }

    private static void createTable(String table) {
        TableOperations tops = client.tableOperations();
        MacTestUtil.createOrRecreate(tops, table);
        // Keep both raw values until compaction and expose duplicate entries if aggregation does not run.
        MacTestUtil.removePropertiesAndWait(tops, table,
                        Set.of("table.iterator.scan.vers", "table.iterator.scan.vers.opt.maxVersions", "table.iterator.minc.vers",
                                        "table.iterator.minc.vers.opt.maxVersions", "table.iterator.majc.vers", "table.iterator.majc.vers.opt.maxVersions"));
    }

    private static void write(String table, String term, String field, String... uids) throws Exception {
        Mutation mutation = new Mutation(term);
        for (int i = 0; i < uids.length; i++) {
            mutation.put(field, SHARD, i + 1, uid(uids[i]));
        }
        try (BatchWriter writer = client.createBatchWriter(table)) {
            writer.addMutation(mutation);
        }
    }

    private static Value uid(String uid) {
        return new Value(Uid.List.newBuilder().setIGNORE(false).setCOUNT(1).addUID(uid).build().toByteArray());
    }

    private static Map<String,Uid.List> scan(String table) throws Exception {
        Map<String,Uid.List> results = new HashMap<>();
        try (Scanner scanner = client.createScanner(table, Authorizations.EMPTY)) {
            for (Entry<Key,Value> entry : scanner) {
                assertEquals("term", entry.getKey().getRow().toString(), table);
                assertEquals(SHARD, entry.getKey().getColumnQualifier().toString(), table);
                String field = entry.getKey().getColumnFamily().toString();
                assertNull(results.put(field, Uid.List.parseFrom(entry.getValue().get())), table + ": duplicate entry for " + field);
            }
        }
        return results;
    }

    private static void assertUids(Uid.List value, boolean ignore, int count, String... uids) {
        assertNotNull(value);
        assertEquals(ignore, value.getIGNORE());
        assertEquals(count, value.getCOUNT());
        assertEquals(uids.length, value.getUIDCount());
        assertEquals(Set.of(uids), Set.copyOf(value.getUIDList()));
        assertEquals(0, value.getREMOVEDUIDCount());
    }
}
