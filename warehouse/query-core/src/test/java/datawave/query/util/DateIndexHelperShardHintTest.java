package datawave.query.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.BitSet;
import java.util.Set;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.Authorizations;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.cache.CacheManager;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;

import datawave.accumulo.inmemory.InMemoryAccumuloClient;
import datawave.accumulo.inmemory.InMemoryInstance;
import datawave.ingest.mapreduce.handler.dateindex.DateIndexUtil;
import datawave.ingest.mapreduce.handler.shard.NumShards;
import datawave.table.constants.TableName;

@ExtendWith(SpringExtension.class)
@ContextConfiguration(locations = {"classpath:/MetadataHelperContext.xml", "classpath:/CacheContext.xml"})
class DateIndexHelperShardHintTest {

    private static final String METADATA_TABLE = "test.metadata";

    @Autowired
    private DateIndexHelperFactory helperFactory;
    @Autowired
    @Qualifier("dateIndexHelperCacheManager")
    private CacheManager dateIndexHelperCacheManager;

    private AccumuloClient client;

    @BeforeEach
    void setup() throws Exception {
        dateIndexHelperCacheManager.getCache("getShardsAndDaysHint").clear();
        client = new InMemoryAccumuloClient("root", new InMemoryInstance());
        client.namespaceOperations().create("test");
        client.tableOperations().create(METADATA_TABLE);
        client.tableOperations().create(TableName.METADATA);
        client.tableOperations().create(TableName.DATE_INDEX);
    }

    @AfterEach
    void tearDown() {
        client.close();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void sparseShardsDoNotCollapseBasedOnHighestSetBit(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 17);
        writeShards("20100102", "low", 0, 1, 2);
        writeShards("20100102", "high", 0, 1, 16);

        DateIndexHelper helper = helper(useIterator, 0.99f);
        assertEquals("20100102_0,20100102_1,20100102_2", hint(helper, "20100102", "20100102", Set.of("low")));
        assertEquals("20100102_0,20100102_1,20100102_16", hint(helper, "20100102", "20100102", Set.of("high")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void allShardsCollapseToDay(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 17);
        BitSet bits = new BitSet(17);
        bits.set(0, 17);
        writeBits("20100102", "test", bits);

        assertEquals("20100102", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void collapseThresholdUsesConfiguredCountIncludingUnsetTrailingShards(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 4);
        writeShards("20100102", "low", 0, 1, 2);
        writeShards("20100102", "high", 0, 1, 3);

        DateIndexHelper atThreshold = helper(useIterator, 0.75f);
        assertEquals("20100102", hint(atThreshold, "20100102", "20100102", Set.of("low")));
        assertEquals("20100102", hint(atThreshold, "20100102", "20100102", Set.of("high")));

        DateIndexHelper aboveThreshold = helper(useIterator, 0.7501f);
        assertEquals("20100102_0,20100102_1,20100102_2", hint(aboveThreshold, "20100102", "20100102", Set.of("low")));
        assertEquals("20100102_0,20100102_1,20100102_3", hint(aboveThreshold, "20100102", "20100102", Set.of("high")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shardCountChangesApplyOnTheirEffectiveDate(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 3);
        writeShardCount(METADATA_TABLE, "20100103", 17);
        writeShards("20100102", "test", 0, 1, 2);
        writeShards("20100103", "test", 0, 1, 2);

        assertEquals("20100102,20100103_0,20100103_1,20100103_2", hint(helper(useIterator, 0.99f), "20100102", "20100103", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingShardCountPreservesExplicitShards(boolean useIterator) throws Exception {
        writeShards("20100102", "test", 0, 1, 2);

        assertEquals("20100102_0,20100102_1,20100102_2", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void dayBeforeFirstShardCountPreservesExplicitShards(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100103", 3);
        writeShards("20100102", "test", 0, 1, 2);

        assertEquals("20100102_0,20100102_1,20100102_2", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingMetadataTablePreservesExplicitShards(boolean useIterator) throws Exception {
        writeShards("20100102", "test", 0, 1, 2);
        client.tableOperations().delete(METADATA_TABLE);

        assertEquals("20100102_0,20100102_1,20100102_2", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shardsBeyondConfiguredCountAreNotLostToDayCollapse(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 3);
        writeShards("20100102", "test", 0, 1, 16);

        assertEquals("20100102_0,20100102_1,20100102_16", hint(helper(useIterator, 0.5f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void emptyBitsetDoesNotProduceDayHintAtZeroThreshold(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 17);
        writeShards("20100102", "test");

        assertEquals("", hint(helper(useIterator, 0.0f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void singleShardRemainsExplicit(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 17);
        writeShards("20100102", "low", 0);
        writeShards("20100102", "high", 16);
        DateIndexHelper helper = helper(useIterator, 0.99f);

        assertEquals("20100102_0", hint(helper, "20100102", "20100102", Set.of("low")));
        assertEquals("20100102_16", hint(helper, "20100102", "20100102", Set.of("high")));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void singleShardDayRemainsExplicit(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 1);
        writeShards("20100102", "test", 0);

        assertEquals("20100102_0", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void mergedBitsetsUseConfiguredShardCount(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 17);
        writeShards("20100102", "a", 0);
        writeShards("20100102", "b", 1);
        writeShards("20100102", "c", 2);

        assertEquals("20100102_0,20100102_1,20100102_2", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void metadataTableIsPartOfHintCacheKey(boolean useIterator) throws Exception {
        writeShardCount(METADATA_TABLE, "20100101", 17);
        writeShardCount(TableName.METADATA, "20100101", 3);
        writeShards("20100102", "test", 0, 1, 2);

        assertEquals("20100102_0,20100102_1,20100102_2", hint(helper(useIterator, 0.99f), "20100102", "20100102", Set.of()));
        DateIndexHelper defaultMetadata = helperFactory.createDateIndexHelper().initialize(client, TableName.DATE_INDEX, Set.of(Authorizations.EMPTY), 2,
                        0.99f);
        defaultMetadata.setUseIterator(useIterator);
        assertEquals("20100102", hint(defaultMetadata, "20100102", "20100102", Set.of()));
    }

    private DateIndexHelper helper(boolean useIterator, float threshold) {
        DateIndexHelper helper = helperFactory.createDateIndexHelper().initialize(client, TableName.DATE_INDEX, METADATA_TABLE, Set.of(Authorizations.EMPTY), 2,
                        threshold);
        helper.setUseIterator(useIterator);
        return helper;
    }

    private String hint(DateIndexHelper helper, String begin, String end, Set<String> datatypeFilter) throws Exception {
        return helper.getShardsAndDaysHint("LOAD_DATE", DateIndexUtil.getBeginDate(begin), DateIndexUtil.getEndDate(end), DateIndexUtil.getBeginDate(begin),
                        DateIndexUtil.getEndDate(end), datatypeFilter);
    }

    private void writeShardCount(String table, String effectiveDate, int count) throws Exception {
        try (BatchWriter writer = client.createBatchWriter(table)) {
            Mutation mutation = new Mutation(NumShards.NUM_SHARDS);
            mutation.put(NumShards.NUM_SHARDS_CF.toString(), effectiveDate + '_' + count, new Value());
            writer.addMutation(mutation);
        }
    }

    private void writeShards(String day, String datatype, int... shards) throws Exception {
        BitSet bits = new BitSet(17);
        for (int shard : shards) {
            bits.set(shard);
        }
        writeBits(day, datatype, bits);
    }

    private void writeBits(String day, String datatype, BitSet bits) throws Exception {
        try (BatchWriter writer = client.createBatchWriter(TableName.DATE_INDEX)) {
            Mutation mutation = new Mutation(day);
            mutation.put("LOADED", day + '\0' + datatype + "\0LOAD_DATE", new Value(bits.toByteArray()));
            writer.addMutation(mutation);
        }
    }
}
