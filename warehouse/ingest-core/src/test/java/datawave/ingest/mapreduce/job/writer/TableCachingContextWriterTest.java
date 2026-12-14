package datawave.ingest.mapreduce.job.writer;

import static datawave.ingest.mapreduce.job.reduce.AggregatingReducer.MILLISPERDAY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.apache.hadoop.mapreduce.counters.GenericCounter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedConstruction;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.Multimap;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.mapreduce.job.reduce.AggregatingReducer;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyAggregatingReducerTest;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyDedupeCombiner;
import datawave.ingest.metric.IngestOutput;

class TableCachingContextWriterTest {
    private static final String TABLE = "edge";
    private static final long TIME = 3 * MILLISPERDAY + 1;
    private final Configuration conf = new Configuration(false);
    private final TableCachingContextWriter writer = new TableCachingContextWriter();
    private final Multimap<BulkIngestKey,Value> output = ArrayListMultimap.create();
    private final GenericCounter duplicates = new GenericCounter();
    private final GenericCounter flushed = new GenericCounter();
    private final GenericCounter flushes = new GenericCounter();
    private TaskInputOutputContext<?,?,BulkIngestKey,Value> context;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setup() throws Exception {
        conf.set(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES, TABLE);
        conf.setBoolean(BulkIngestKeyDedupeCombiner.USING_COMBINER, true);
        context = mock(TaskInputOutputContext.class);
        when(context.getConfiguration()).thenReturn(conf);
        when(context.getCounter(IngestOutput.TIMESTAMP_DUPLICATE)).thenReturn(duplicates);
        when(context.getCounter(IngestOutput.MERGED_VALUE)).thenReturn(new GenericCounter());
        when(context.getCounter(TableCachingContextWriter.FLUSHED_BUFFER_TOTAL, TABLE)).thenReturn(flushed);
        when(context.getCounter(TableCachingContextWriter.FLUSHED_BUFFER_COUNTER, TABLE)).thenReturn(flushes);
        doAnswer(call -> {
            output.put(call.getArgument(0), call.getArgument(1));
            return null;
        }).when(context).write(any(BulkIngestKey.class), any(Value.class));
    }

    private void configureCache(int limit) throws Exception {
        conf.setInt(TABLE + TableCachingContextWriter.TABLES_TO_CACHE_SUFFIX, limit);
        Map<String,String> options = Map.of(TableConfigurationUtil.ITERATOR_CLASS_MARKER, BulkIngestKeyAggregatingReducerTest.testCombiner.class.getName());
        try (MockedConstruction<TableConfigurationUtil> ignored = mockConstruction(TableConfigurationUtil.class,
                        (util, ctx) -> when(util.getTableCombiners(TABLE)).thenReturn(Map.of(1, options)))) {
            writer.setup(conf, false);
        }
    }

    private static BulkIngestKey key(long timestamp) {
        return new BulkIngestKey(new Text(TABLE), new Key("r", "f", "q", "vis", timestamp));
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 100})
    void retainsDistinctMillisUntilThresholdOrCleanup(int limit) throws Exception {
        conf.set(AggregatingReducer.INGEST_VALUE_DEDUP_BY_TIMESTAMP_KEY, TABLE);
        configureCache(limit);
        BulkIngestKey input = key(TIME);
        Map<BulkIngestKey,Value> original = new HashMap<>();
        Value first = new Value("first");
        original.put(input, first);
        writer.write(input, first, context);
        writer.write(key(TIME), new Value("second"), context);
        writer.commit(context);
        assertEquals(first, original.get(key(TIME)));
        assertEquals(TIME, input.getKey().getTimestamp());

        // Revisit the original group before another group can trigger a flush.
        writer.write(key(TIME), new Value("third"), context);
        writer.commit(context);
        assertTrue(output.isEmpty());

        // A distinct millisecond group emits the same key and value.
        writer.write(key(TIME + 1), first, context);
        writer.write(key(TIME + 1), new Value("fourth"), context);
        writer.commit(context);
        assertEquals(limit == 2 ? 2 : 0, output.size());
        writer.cleanup(context);

        assertEquals(2, output.size());
        assertEquals(List.of(first, first), output.get(key(-3)));
        assertEquals(3, duplicates.getValue());
        assertEquals(2, flushed.getValue());
        assertEquals(1, flushes.getValue());
    }

    @Test
    void flushesUnchangedAndRewrittenGroupsTogether() throws Exception {
        conf.set(AggregatingReducer.INGEST_VALUE_DEDUP_BY_TIMESTAMP_KEY, TABLE);
        configureCache(100);
        Value repeated = new Value("repeated");
        Value single = new Value("single");
        writer.write(key(TIME), repeated, context);
        writer.write(key(TIME + 1), single, context);
        writer.commit(context);
        writer.write(key(TIME), repeated, context);
        writer.commit(context);
        writer.cleanup(context);

        assertEquals(2, output.size());
        assertEquals(List.of(repeated), output.get(key(-3)));
        assertEquals(List.of(single), output.get(key(TIME + 1)));
        assertEquals(1, duplicates.getValue());
        assertEquals(2, flushed.getValue());
    }

    @Test
    void discardsPartialCombinerOutputAfterFailure() throws Exception {
        conf.set(AggregatingReducer.INGEST_VALUE_DEDUP_BY_TIMESTAMP_KEY, TABLE);
        configureCache(100);
        // The combiner reports progress after emitting the first value.
        doThrow(new IllegalStateException()).doNothing().when(context).progress();
        writer.write(key(TIME), new Value("failed"), context);
        writer.write(key(TIME), new Value("duplicate"), context);
        assertThrows(IllegalStateException.class, () -> writer.commit(context));
        writer.rollback();

        writer.write(key(TIME), new Value("retry"), context);
        writer.write(key(TIME), new Value("duplicate"), context);
        writer.commit(context);
        writer.cleanup(context);
        assertEquals(List.of(new Value("retry")), output.get(key(-3)));
    }

    @Test
    void aggregatesUnchangedKeysAcrossCommits() throws Exception {
        configureCache(100);
        writer.write(key(TIME), new Value("a"), context);
        writer.commit(context);
        writer.write(key(TIME), new Value("b"), context);
        writer.write(key(TIME + 1), new Value("c"), context);
        writer.commit(context);
        assertTrue(output.isEmpty());
        writer.cleanup(context);
        assertEquals(2, output.size());
        assertEquals(List.of(new Value("ba")), output.get(key(TIME)));
        assertEquals(List.of(new Value("c")), output.get(key(TIME + 1)));
    }

    @Test
    void retainsMultipleOutputsWhenAggregationIsDisabled() throws Exception {
        conf.setBoolean(TABLE + AggregatingReducer.USE_AGGREGATOR_PROPERTY, false);
        configureCache(100);
        writer.write(key(TIME), new Value("a"), context);
        writer.write(key(TIME), new Value("b"), context);
        writer.commit(context);
        writer.cleanup(context);
        assertEquals(2, output.size());
        assertTrue(output.containsEntry(key(TIME), new Value("a")));
        assertTrue(output.containsEntry(key(TIME), new Value("b")));
    }
}
