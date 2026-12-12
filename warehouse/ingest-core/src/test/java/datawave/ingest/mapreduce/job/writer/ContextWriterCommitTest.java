package datawave.ingest.mapreduce.job.writer;

import static java.util.Map.entry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableListMultimap;
import com.google.common.collect.Multimap;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.ConstraintChecker;
import datawave.ingest.mapreduce.job.NonemptyVisibilityConstraint;
import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.mapreduce.job.reduce.AggregatingReducer;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyDedupeCombiner;
import datawave.ingest.test.StandaloneStatusReporter;
import datawave.ingest.test.StandaloneTaskAttemptContext;

class ContextWriterCommitTest {
    private static final String DIRECT = "directTable";
    private static final String CACHED = "cachedTable";

    private final Configuration conf = new Configuration(false);
    private final BulkIngestKey key = new BulkIngestKey(new Text(DIRECT), new Key("row", "cf", "cq", "A", 1L));
    private final Value first = new Value("first");
    private final Value second = new Value("second");
    private final List<Map.Entry<BulkIngestKey,Value>> output = new ArrayList<>();
    private boolean failNextWrite;
    private final StandaloneTaskAttemptContext<?,?,BulkIngestKey,Value> context = new StandaloneTaskAttemptContext<>(conf, new StandaloneStatusReporter()) {
        @Override
        public void write(BulkIngestKey key, Value value) throws IOException {
            if (failNextWrite) {
                failNextWrite = false;
                throw new IOException("simulated output failure");
            }
            output.add(entry(key, value));
        }
    };

    @BeforeEach
    void configure() {
        conf.setStrings(TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES, DIRECT, CACHED);
        conf.setBoolean(AbstractContextWriter.CONTEXT_WRITER_COUNTERS, true);
    }

    private TableCachingContextWriter tableWriter() throws Exception {
        conf.setBoolean(BulkIngestKeyDedupeCombiner.USING_COMBINER, true);
        conf.setInt(CACHED + TableCachingContextWriter.TABLES_TO_CACHE_SUFFIX, 2);
        TableCachingContextWriter writer = new TableCachingContextWriter();
        // No Accumulo connection or table-specific combiners are needed for these tables.
        try (MockedConstruction<TableConfigurationUtil> ignored = Mockito.mockConstruction(TableConfigurationUtil.class)) {
            writer.setup(conf, true);
        }
        return writer;
    }

    @Test
    void rejectedWritePreservesPendingEntryAndRollbackReversesCounters() throws Exception {
        conf.set(ConstraintChecker.INITIALIZERS, NonemptyVisibilityConstraint.Initializer.class.getName());
        conf.set(NonemptyVisibilityConstraint.Initializer.TABLE_CONFIG, DIRECT);
        BulkContextWriter writer = new BulkContextWriter();
        writer.setup(conf, true);
        writer.write(key, first, context);
        BulkIngestKey invalid = new BulkIngestKey(new Text(DIRECT), new Key("noVisibility"));
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> writer.write(invalid, second, context));
        assertTrue(output.isEmpty());
        writer.commit(context);
        writer.write(key, second, context);
        writer.rollback();
        writer.cleanup(context);
        assertEquals(List.of(entry(key, first)), output);
        assertEquals(1, context.getCounter("ContextWriter", "BulkContextWriter").getValue());
        assertEquals(1, context.getCounter("CB Insert", DIRECT).getValue());
    }

    @Test
    void bulkWriteAfterSingleEntryKeepsOrderAndDuplicates() throws Exception {
        BulkContextWriter writer = new BulkContextWriter();
        writer.setup(conf, true);
        writer.write(key, first, context);
        writer.write(ImmutableListMultimap.of(key, second, key, first), context);
        writer.write(key, first, context);
        assertTrue(output.isEmpty());
        writer.cleanup(context);
        assertEquals(List.of(entry(key, first), entry(key, second), entry(key, first), entry(key, first)), output);
        assertEquals(4, context.getCounter("CB Insert", DIRECT).getValue());
    }

    @Test
    void autoCommitCountsPairsAndTriggersOnlyAboveLimit() throws Exception {
        conf.setInt(AbstractContextWriter.CONTEXT_WRITER_MAX_CACHE_SIZE, 1);
        BulkContextWriter writer = new BulkContextWriter();
        writer.setup(conf, false);
        writer.write(key, first, context);
        assertTrue(output.isEmpty());
        writer.write(key, second, context);
        assertEquals(List.of(entry(key, first), entry(key, second)), output);
        writer.write(key, first, context);
        writer.cleanup(context);
        assertEquals(List.of(entry(key, first), entry(key, second), entry(key, first)), output);
    }

    @Test
    void zeroLimitCommitsEachPairImmediately() throws Exception {
        conf.setInt(AbstractContextWriter.CONTEXT_WRITER_MAX_CACHE_SIZE, 0);
        TableCachingContextWriter writer = tableWriter();
        writer.write(key, first, context);
        assertEquals(List.of(entry(key, first)), output);
        writer.write(key, first, context);
        writer.cleanup(context);
        assertEquals(List.of(entry(key, first), entry(key, first)), output);
    }

    @Test
    void failedDownstreamCommitCanBeRetriedOrRolledBack() throws Exception {
        TableCachingContextWriter writer = tableWriter();
        writer.write(key, first, context);
        failNextWrite = true;
        assertThrows(IOException.class, () -> writer.commit(context));
        writer.commit(context);
        writer.write(key, second, context);
        failNextWrite = true;
        assertThrows(IOException.class, () -> writer.commit(context));
        writer.rollback();
        writer.cleanup(context);
        assertEquals(List.of(entry(key, first)), output);
        assertEquals(1, context.getCounter("CB Insert", DIRECT).getValue());
    }

    @Test
    void cachedKeySurvivesRollbackAtThresholdAndCombinesOnCollision() throws Exception {
        TableCachingContextWriter writer = tableWriter();
        BulkIngestKey a = new BulkIngestKey(new Text(CACHED), new Key("a"));
        BulkIngestKey b = new BulkIngestKey(new Text(CACHED), new Key("b"));
        writer.write(a, first, context);
        writer.commit(context);

        // With no table combiner, the first incoming value wins over the previously cached value.
        writer.write(a, second, context);
        writer.commit(context);
        writer.write(b, first, context);
        writer.rollback();
        writer.write(key, first, context);
        writer.commit(context);
        assertEquals(List.of(entry(key, first)), output);

        writer.write(b, second, context);
        writer.commit(context);
        assertEquals(3, output.size());
        assertEquals(Set.of(entry(a, second), entry(b, second)), Set.copyOf(output.subList(1, 3)));
        writer.cleanup(context);
        assertEquals(1, context.getCounter(TableCachingContextWriter.FLUSHED_BUFFER_COUNTER, CACHED).getValue());
        assertEquals(2, context.getCounter(TableCachingContextWriter.FLUSHED_BUFFER_TOTAL, CACHED).getValue());
        assertEquals(2, context.getCounter("CB Insert", CACHED).getValue());
    }

    @Test
    void tableThresholdCountsDistinctValuesForTheSameKeyWhenAggregationIsDisabled() throws Exception {
        conf.setBoolean(CACHED + AggregatingReducer.USE_AGGREGATOR_PROPERTY, false);
        TableCachingContextWriter writer = tableWriter();
        BulkIngestKey cached = new BulkIngestKey(new Text(CACHED), new Key("a"));
        writer.write(cached, first, context);
        writer.commit(context);
        assertTrue(output.isEmpty());
        writer.write(cached, second, context);
        writer.commit(context);
        assertEquals(2, output.size());
        assertEquals(Set.of(entry(cached, first), entry(cached, second)), Set.copyOf(output));
        writer.cleanup(context);
    }

    @Test
    void tableWriterDeduplicatesWithinCommitOnly() throws Exception {
        TableCachingContextWriter writer = tableWriter();
        writer.write(key, first, context);
        writer.write(key, first, context);
        writer.commit(context);
        assertEquals(List.of(entry(key, first)), output);
        writer.write(key, first, context);
        writer.cleanup(context);
        assertEquals(List.of(entry(key, first), entry(key, first)), output);
    }

    @Test
    void rolledBackCollisionDoesNotReplacePreviouslyCommittedValue() throws Exception {
        TableCachingContextWriter writer = tableWriter();
        BulkIngestKey cached = new BulkIngestKey(new Text(CACHED), new Key("a"));
        writer.write(cached, first, context);
        writer.commit(context);
        writer.write(cached, second, context);
        writer.rollback();
        writer.cleanup(context);
        assertEquals(List.of(entry(cached, first)), output);
    }

    @Test
    void changingDelegatePreservesStagedEntry() throws Exception {
        TableCachingContextWriter writer = tableWriter();
        writer.write(key, first, context);
        conf.setClass(TableCachingContextWriter.CONTEXT_WRITER_CLASS, CustomBulkWriter.class, ContextWriter.class);
        try (MockedConstruction<TableConfigurationUtil> ignored = Mockito.mockConstruction(TableConfigurationUtil.class)) {
            writer.setup(conf, true);
        }
        writer.cleanup(context);
        assertEquals(List.of(entry(key, new Value("first-batch-flush"))), output);
    }

    @Test
    void customDelegateReceivesMultimapAndFlushCallbacksForSingleEntry() throws Exception {
        conf.setClass(TableCachingContextWriter.CONTEXT_WRITER_CLASS, CustomBulkWriter.class, ContextWriter.class);
        TableCachingContextWriter writer = tableWriter();
        writer.write(key, first, context);
        writer.commit(context);
        assertEquals(List.of(entry(key, new Value("first-batch-flush"))), output);
        writer.cleanup(context);
    }

    public static class CustomBulkWriter extends BulkContextWriter {
        @Override
        public void write(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                        throws IOException, InterruptedException {
            for (Map.Entry<BulkIngestKey,Value> entry : entries.entries()) {
                write(entry.getKey(), new Value(entry.getValue() + "-batch"), context);
            }
        }

        @Override
        protected void flush(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                        throws IOException, InterruptedException {
            for (Map.Entry<BulkIngestKey,Value> entry : entries.entries()) {
                context.write(entry.getKey(), new Value(entry.getValue() + "-flush"));
            }
        }
    }
}
