package datawave.ingest.mapreduce.job.reduce;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.iterators.IteratorUtil.IteratorScope;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.apache.hadoop.mapreduce.counters.GenericCounter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.google.common.collect.TreeMultimap;

import datawave.ingest.config.TableConfigCache;
import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.metric.IngestOutput;
import datawave.ingest.protobuf.Uid;
import datawave.ingest.table.aggregator.GlobalIndexUidAggregator;
import datawave.ingest.table.aggregator.KeepCountOnlyNoUidAggregator;
import datawave.ingest.table.aggregator.KeepCountOnlyUidAggregator;
import datawave.ingest.table.aggregator.ScopedAggregatorOptions;
import datawave.iterators.PropogatingIterator;
import datawave.iterators.SortedMultiMapIterator;
import datawave.iterators.TotalAggregatingIterator;

class ScopedAggregatorOptionsTest {
    private Configuration conf;
    private TableConfigCache cache;
    private Map<String,Map<String,String>> previousConfigs;

    @BeforeEach
    void setup() throws Exception {
        conf = new Configuration(false);
        conf.set(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES, "shardIndex");
        conf.set("accumulo.username", "test");
        conf.set("accumulo.password", "dGVzdA==");
        conf.set("accumulo.instance.name", "test");
        conf.set("accumulo.zookeepers", "unused");
        conf.setBoolean(BulkIngestKeyDedupeCombiner.USING_COMBINER, true);
        cache = TableConfigCache.getCurrentCache(conf);
        previousConfigs = cache.isInitialized() ? new HashMap<>(cache.getAllTableProperties()) : Map.of();
    }

    @AfterEach
    void restoreCache() {
        cache.setTableConfigs(previousConfigs);
    }

    private Map<String,String> options(String defaultColumn, Class<? extends GlobalIndexUidAggregator> aggregatorClass) {
        return Map.of(defaultColumn, aggregatorClass.getName(), "options." + defaultColumn + ".maxUids", "0", "UUID", aggregatorClass.getName(),
                        "options.UUID.maxUids", "2");
    }

    private void cacheOptions(Map<String,String> options) {
        Map<String,String> properties = new HashMap<>();
        properties.put("table.iterator.minc.UIDAggregator", "19," + TotalAggregatingIterator.class.getName());
        options.forEach((name, value) -> properties.put("table.iterator.minc.UIDAggregator.opt." + name, value));
        cache.setTableConfigs(Map.of("shardIndex", properties));
    }

    private static Stream<Arguments> ingestCases() {
        return Stream.of(false, true).flatMap(combiner -> Stream.of(GlobalIndexUidAggregator.class, KeepCountOnlyUidAggregator.class)
                        .map(aggregatorClass -> Arguments.of(combiner, aggregatorClass)));
    }

    @ParameterizedTest
    @MethodSource("ingestCases")
    void ingestUsesCachedFieldOptionsAndRetainsConfigurationAcrossKeys(boolean combiner, Class<? extends GlobalIndexUidAggregator> aggregatorClass)
                    throws Exception {
        for (String defaultColumn : List.of("*", "DEFAULT")) {
            cacheOptions(options(defaultColumn, aggregatorClass));
            AggregatingReducer<BulkIngestKey,Value,BulkIngestKey,Value> reducer = combiner ? new BulkIngestKeyDedupeCombiner<>()
                            : new BulkIngestKeyAggregatingReducer<>();
            reducer.setup(conf);
            List<Value> output = new ArrayList<>();
            TaskInputOutputContext<?,?,BulkIngestKey,Value> context = context(output);
            Text table = new Text("shardIndex");

            // UUID keeps both UIDs at its configured limit.
            reducer.doReduce(new BulkIngestKey(table, new Key("row1_uuid_at_limit", "UUID", "shard")), List.of(uid("a"), uid("b")), context);
            assertEquals(1, output.size());
            assertUids(output.get(0), false, 2);

            // Other fields use the default count-only configuration.
            reducer.doReduce(new BulkIngestKey(table, new Key("row2_other_field", "OTHER", "shard")), List.of(uid("a"), uid("b")), context);
            assertEquals(2, output.size());
            assertUids(output.get(1), true, 2);

            // Exceeding UUID's limit drops the UIDs but preserves the count.
            reducer.doReduce(new BulkIngestKey(table, new Key("row3_uuid_over_limit", "UUID", "shard")), List.of(uid("a"), uid("b"), uid("c")), context);
            assertEquals(3, output.size());
            assertUids(output.get(2), true, 3);

            // A later UUID key starts fresh and still uses the configured limit.
            reducer.doReduce(new BulkIngestKey(table, new Key("row4_uuid_after_reset", "UUID", "shard")), List.of(uid("a"), uid("b")), context);
            assertEquals(4, output.size());
            assertUids(output.get(3), false, 2);
        }
    }

    private static Stream<Arguments> compactionCases() {
        List<Arguments> cases = new ArrayList<>();
        for (String defaultColumn : List.of("*", "DEFAULT")) {
            for (Class<? extends GlobalIndexUidAggregator> aggregatorClass : List.of(GlobalIndexUidAggregator.class, KeepCountOnlyUidAggregator.class)) {
                cases.add(Arguments.of(IteratorScope.minc, false, defaultColumn, aggregatorClass));
                cases.add(Arguments.of(IteratorScope.scan, false, defaultColumn, aggregatorClass));
                cases.add(Arguments.of(IteratorScope.majc, false, defaultColumn, aggregatorClass));
                cases.add(Arguments.of(IteratorScope.majc, true, defaultColumn, aggregatorClass));
            }
        }
        return cases.stream();
    }

    @ParameterizedTest
    @MethodSource("compactionCases")
    void tableIteratorAndDeepCopyUseFieldOptions(IteratorScope scope, boolean full, String defaultColumn,
                    Class<? extends GlobalIndexUidAggregator> aggregatorClass) throws Exception {
        IteratorEnvironment env = environment(scope, full);
        TreeMultimap<Key,Value> input = TreeMultimap.create();
        for (String row : List.of("row1", "row2")) {
            for (String field : List.of("UUID", "OTHER")) {
                input.put(new Key(row, field, "shard", 2), uid("a"));
                input.put(new Key(row, field, "shard", 1), uid("b"));
            }
        }
        PropogatingIterator iterator = new TotalAggregatingIterator();
        iterator.init(new SortedMultiMapIterator(input), options(defaultColumn, aggregatorClass), env);
        for (PropogatingIterator copy : List.of(iterator, iterator.deepCopy(env))) {
            copy.seek(new Range(), Collections.emptyList(), false);
            int results = 0;
            while (copy.hasTop()) {
                assertUids(copy.getTopValue(), !copy.getTopKey().getColumnFamily().toString().equals("UUID"), 2);
                copy.next();
                results++;
            }
            assertEquals(4, results);
        }
    }

    private static Stream<Map<String,String>> invalidOptions() {
        String aggregator = KeepCountOnlyUidAggregator.class.getName();
        return Stream.of(Map.of("*", aggregator, "options.*.maxUids", "-1"), Map.of("*", aggregator, "options.*.maxUids", "many"),
                        Map.of("*", aggregator, "options.*.maxUids", "2147483648"), Map.of("*", aggregator, "options.*.maxUid", "2"),
                        Map.of("*", aggregator, "options.UUID.maxUids", "2"), Map.of("*", aggregator, "options.*.", "2"),
                        Map.of("*", AggregatingReducerTest.testCombiner.class.getName(), "options.*.maxUids", "2"));
    }

    @ParameterizedTest
    @MethodSource("invalidOptions")
    void invalidOptionsFailBeforeIngestOrCompaction(Map<String,String> options) {
        assertThrows(IllegalArgumentException.class, () -> new AggregatingReducer.CustomColumnToClassMapping(19, options));
        assertThrows(IllegalArgumentException.class, () -> new TotalAggregatingIterator().init(null, options, environment(IteratorScope.minc, false)));
        cacheOptions(options);
        assertThrows(IllegalArgumentException.class, () -> new BulkIngestKeyAggregatingReducer<>().setup(conf));
        assertThrows(IllegalArgumentException.class, () -> new BulkIngestKeyDedupeCombiner<>().setup(conf));
    }

    @Test
    void dottedColumnsUseTheirOwnOptions() {
        String aggregator = KeepCountOnlyUidAggregator.class.getName();
        Map<String,Map<String,String>> parsed = ScopedAggregatorOptions
                        .parse(Map.of("FIELD", aggregator, "FIELD.SUB", aggregator, "options.FIELD.maxUids", "0", "options.FIELD.SUB.maxUids", "2"));
        assertEquals(Map.of("maxUids", "0"), parsed.get("FIELD"));
        assertEquals(Map.of("maxUids", "2"), parsed.get("FIELD.SUB"));
    }

    @Test
    void qualifiedIngestMappingAndLegacyDefaultsArePreserved() {
        AggregatingReducer.CustomColumnToClassMapping mapping = new AggregatingReducer.CustomColumnToClassMapping(19, Map.of("FIELD:qualifier",
                        GlobalIndexUidAggregator.class.getName(), "options.FIELD:qualifier.maxUids", "2", "*", KeepCountOnlyNoUidAggregator.class.getName()));
        assertEquals(2, ((GlobalIndexUidAggregator) mapping.getObject(new Key("row", "FIELD", "qualifier"))).maxUids);
        assertEquals(0, ((GlobalIndexUidAggregator) mapping.getObject(new Key("row", "OTHER"))).maxUids);
        assertEquals(GlobalIndexUidAggregator.MAX, new GlobalIndexUidAggregator().maxUids);
        assertEquals(GlobalIndexUidAggregator.MAX, new KeepCountOnlyUidAggregator().maxUids);
    }

    @ParameterizedTest
    @ValueSource(strings = {"*", "DEFAULT"})
    void reinitializationRemovesOldLimitsAndMappingsFromIteratorCopies(String alias) throws Exception {
        IteratorEnvironment env = environment(IteratorScope.minc, false);
        String aggregator = GlobalIndexUidAggregator.class.getName();
        TreeMultimap<Key,Value> input = TreeMultimap.create();
        for (String field : List.of("UUID", "OTHER")) {
            input.put(new Key("row", field, "shard", 2), uid("a"));
            input.put(new Key("row", field, "shard", 1), uid("b"));
        }
        PropogatingIterator iterator = new TotalAggregatingIterator();
        iterator.init(new SortedMultiMapIterator(input),
                        Map.of(alias, aggregator, "options." + alias + ".maxUids", "0", "UUID", aggregator, "options.UUID.maxUids", "0"), env);
        iterator.seek(new Range(), Collections.emptyList(), false);
        assertTrue(Uid.List.parseFrom(iterator.getTopValue().get()).getIGNORE());

        iterator.init(new SortedMultiMapIterator(input), Map.of("UUID", aggregator), env);
        for (PropogatingIterator copy : List.of(iterator, iterator.deepCopy(env))) {
            copy.seek(new Range(), Collections.emptyList(), false);
            int results = 0;
            while (copy.hasTop()) {
                int count = copy.getTopKey().getColumnFamily().toString().equals("UUID") ? 2 : 1;
                assertUids(copy.getTopValue(), false, count);
                copy.next();
                results++;
            }
            assertEquals(3, results);
        }
    }

    private static IteratorEnvironment environment(IteratorScope scope, boolean full) {
        IteratorEnvironment env = mock(IteratorEnvironment.class);
        when(env.getIteratorScope()).thenReturn(scope);
        when(env.isFullMajorCompaction()).thenReturn(full);
        return env;
    }

    private static Value uid(String uid) {
        return new Value(Uid.List.newBuilder().setIGNORE(false).setCOUNT(1).addUID(uid).build().toByteArray());
    }

    private static void assertUids(Value value, boolean ignore, int count) throws Exception {
        Uid.List result = Uid.List.parseFrom(value.get());
        assertEquals(count, result.getCOUNT());
        if (ignore) {
            assertTrue(result.getIGNORE());
            assertEquals(0, result.getUIDCount());
        } else {
            assertFalse(result.getIGNORE());
            assertEquals(count, result.getUIDCount());
        }
    }

    @SuppressWarnings("unchecked")
    private TaskInputOutputContext<?,?,BulkIngestKey,Value> context(List<Value> output) throws Exception {
        TaskInputOutputContext<?,?,BulkIngestKey,Value> context = mock(TaskInputOutputContext.class);
        when(context.getConfiguration()).thenReturn(conf);
        when(context.getCounter(any(IngestOutput.class))).thenReturn(new GenericCounter());
        doAnswer(invocation -> {
            output.add(invocation.getArgument(1));
            return null;
        }).when(context).write(any(BulkIngestKey.class), any(Value.class));
        return context;
    }
}
