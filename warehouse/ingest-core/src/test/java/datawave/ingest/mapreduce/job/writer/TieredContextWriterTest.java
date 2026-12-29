package datawave.ingest.mapreduce.job.writer;

import static datawave.ingest.mapreduce.job.ConstraintChecker.INITIALIZERS;
import static datawave.ingest.mapreduce.job.TableConfigurationUtil.ITERATOR_CLASS_MARKER;
import static datawave.ingest.mapreduce.job.TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES;
import static datawave.ingest.mapreduce.job.reduce.AggregatingReducer.USE_AGGREGATOR_PROPERTY;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.iterators.SortedKeyValueIterator;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.apache.hadoop.mapreduce.counters.GenericCounter;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.mockito.MockedConstruction;
import org.mockito.Mockito;

import datawave.ingest.mapreduce.StandaloneStatusReporter;
import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.ConstraintChecker;
import datawave.ingest.mapreduce.job.NonemptyVisibilityConstraint;
import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.metric.IngestOutput;
import datawave.ingest.metric.IngestProcess;
import datawave.ingest.protobuf.Uid;
import datawave.ingest.table.aggregator.GlobalIndexUidAggregator;
import datawave.ingest.test.StandaloneTaskAttemptContext;

public class TieredContextWriterTest {

    private MockedConstruction<TableConfigurationUtil> tcuConstruction;

    @AfterEach
    public void tearDown() {
        if (tcuConstruction != null) {
            tcuConstruction.close();
            tcuConstruction = null;
        }
    }

    @Test
    public void streamingBulkPreservesOrderWithZeroCommits() throws Exception {
        Configuration conf = new Configuration(false);
        conf.setStrings(JOB_OUTPUT_TABLE_NAMES, "t1");
        conf.setBoolean(AbstractContextWriter.CONTEXT_WRITER_COUNTERS, true);

        List<BulkIngestKey> writtenKeys = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = mockBulkContext(conf, writtenKeys, new ArrayList<>());

        StreamingBulkContextWriter writer = new StreamingBulkContextWriter();
        writer.setup(conf, true);

        BulkIngestKey k1 = new BulkIngestKey(new Text("t1"), new Key("a", "cf", "cq", "", 10L));
        BulkIngestKey k2 = new BulkIngestKey(new Text("t1"), new Key("b", "cf", "cq", "", 10L));
        BulkIngestKey k3 = new BulkIngestKey(new Text("t1"), new Key("c", "cf", "cq", "", 10L));

        writer.write(k1, new Value("v1".getBytes(StandardCharsets.UTF_8)), ctx);
        writer.write(k2, new Value("v2".getBytes(StandardCharsets.UTF_8)), ctx);
        writer.write(k3, new Value("v3".getBytes(StandardCharsets.UTF_8)), ctx);

        // Immediately emitted without calling commit()
        assertEquals(List.of(k1, k2, k3), writtenKeys);

        writer.cleanup(ctx);
        assertEquals(3L, ctx.getCounter("CB Insert", "t1").getValue());
        assertEquals(3L, ctx.getCounter("ContextWriter", "StreamingBulkContextWriter").getValue());
    }

    @Test
    public void streamingLiveWritesMutationsDirectly() throws Exception {
        Configuration conf = new Configuration(false);
        List<Text> tables = new ArrayList<>();
        List<Mutation> mutations = new ArrayList<>();
        TaskInputOutputContext<?,?,Text,Mutation> ctx = mockLiveContext(conf, tables, mutations);

        StreamingLiveContextWriter writer = new StreamingLiveContextWriter();
        writer.setup(conf, false);

        Key putKey = new Key("row1", "cf", "cq", new ColumnVisibility("A"), 42L);
        Key delKey = new Key("row2", "cf", "cq", new ColumnVisibility("A"), 43L);
        delKey.setDeleted(true);

        writer.write(new BulkIngestKey(new Text("t1"), putKey), new Value("val".getBytes(StandardCharsets.UTF_8)), ctx);
        writer.write(new BulkIngestKey(new Text("t1"), delKey), new Value(), ctx);

        assertEquals(2, mutations.size());
        assertFalse(mutations.get(0).getUpdates().get(0).isDeleted());
        assertTrue(mutations.get(1).getUpdates().get(0).isDeleted());
        writer.cleanup(ctx);
    }

    @Test
    public void eventStagingRollbackAbove2500KeysIsFullyAtomic() throws Exception {
        Configuration conf = new Configuration(false);
        List<BulkIngestKey> writtenKeys = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = mockBulkContext(conf, writtenKeys, new ArrayList<>());

        EventStagingContextWriter<BulkIngestKey,Value> staging = new EventStagingContextWriter<>(new StreamingBulkContextWriter());
        staging.setup(conf, false);

        // Event 1: > 2500 keys (would have auto-committed mid-event in legacy AbstractContextWriter!)
        for (int i = 0; i < 3500; i++) {
            staging.write(new BulkIngestKey(new Text("shard"), new Key("row_" + i, "e", "f", "", 1L)), new Value(), ctx);
        }
        assertEquals(0, writtenKeys.size(), "Nothing should leak before commit");

        // Rollback discards all 3500 entries cleanly
        staging.rollback();
        staging.commit(ctx);
        assertEquals(0, writtenKeys.size(), "Rolled back 3500-key event must emit zero entries");

        // Event 2 succeeds and commits cleanly
        BulkIngestKey good = new BulkIngestKey(new Text("shard"), new Key("good", "e", "f", "", 2L));
        staging.write(good, new Value(), ctx);
        staging.commit(ctx);
        assertEquals(List.of(good), writtenKeys);
        staging.cleanup(ctx);
    }

    @Test
    public void eventStagingOverflowCountersAndStrictFailMode() throws Exception {
        // Default escape valve mode: promotes early and records overflow + leak counters
        Configuration conf = new Configuration(false);
        conf.setInt(EventStagingContextWriter.STAGING_MAX_ENTRIES, 3);
        List<BulkIngestKey> writtenKeys = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = mockBulkContext(conf, writtenKeys, new ArrayList<>());

        EventStagingContextWriter<BulkIngestKey,Value> staging = new EventStagingContextWriter<>(new StreamingBulkContextWriter());
        staging.setup(conf, false);

        for (int i = 0; i < 4; i++) {
            staging.write(new BulkIngestKey(new Text("t1"), new Key("r" + i)), new Value(), ctx);
        }
        assertEquals(3, writtenKeys.size());
        assertEquals(1L, ctx.getCounter(IngestProcess.EVENT_STAGING_OVERFLOW).getValue());

        staging.rollback();
        staging.commit(ctx);
        assertEquals(1L, ctx.getCounter(IngestProcess.PARTIAL_ROLLBACK_LEAK).getValue());
        staging.cleanup(ctx);

        // Strict atomic mode: throws EventStagingOverflowException before promoting anything
        Configuration strictConf = new Configuration(false);
        strictConf.setInt(EventStagingContextWriter.STAGING_MAX_ENTRIES, 3);
        strictConf.setBoolean(EventStagingContextWriter.STAGING_FAIL_ON_OVERFLOW, true);
        List<BulkIngestKey> strictWritten = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> strictCtx = mockBulkContext(strictConf, strictWritten, new ArrayList<>());

        EventStagingContextWriter<BulkIngestKey,Value> strictStaging = new EventStagingContextWriter<>(new StreamingBulkContextWriter());
        strictStaging.setup(strictConf, false);

        for (int i = 0; i < 3; i++) {
            strictStaging.write(new BulkIngestKey(new Text("t1"), new Key("r" + i)), new Value(), strictCtx);
        }
        assertThrows(EventStagingContextWriter.EventStagingOverflowException.class,
                        () -> strictStaging.write(new BulkIngestKey(new Text("t1"), new Key("r3")), new Value(), strictCtx));
        strictStaging.rollback();
        strictStaging.commit(strictCtx);
        assertEquals(0, strictWritten.size(), "Strict overflow mode must leave zero leaked keys");
        strictStaging.cleanup(strictCtx);
    }

    @Test
    public void metricsDelegateBypassesRollbackWhileEnforcingConstraints() throws Exception {
        Configuration conf = new Configuration(false);
        conf.set(INITIALIZERS, NonemptyVisibilityConstraint.Initializer.class.getName());
        conf.set(NonemptyVisibilityConstraint.Initializer.TABLE_CONFIG, "metricsTable");

        List<BulkIngestKey> writtenKeys = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = mockBulkContext(conf, writtenKeys, new ArrayList<>());

        EventStagingContextWriter<BulkIngestKey,Value> staging = new EventStagingContextWriter<>(new StreamingBulkContextWriter());
        staging.setup(conf, false);

        ContextWriter<BulkIngestKey,Value> metricsDelegate = staging.getMetricsDelegate();

        // Bad visibility still rejected on metricsDelegate
        BulkIngestKey badMetric = new BulkIngestKey(new Text("metricsTable"), new Key("m1", "cf", "cq", new ColumnVisibility(), 1L));
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> metricsDelegate.write(badMetric, new Value(), ctx));

        // Good metric written mid-event survives an event rollback
        BulkIngestKey eventEntry = new BulkIngestKey(new Text("shard"), new Key("e1", "cf", "cq", new ColumnVisibility("A"), 1L));
        BulkIngestKey goodMetric = new BulkIngestKey(new Text("metricsTable"), new Key("m1", "cf", "cq", new ColumnVisibility("A"), 1L));
        staging.write(eventEntry, new Value(), ctx);
        metricsDelegate.write(goodMetric, new Value(), ctx);
        staging.rollback();
        staging.commit(ctx);
        staging.cleanup(ctx);

        assertEquals(List.of(goodMetric), writtenKeys);
    }

    @Test
    public void inlineCombiningCombinesAcrossEventsAndBypassesShardAndPreservesNonAggDuplicates() throws Exception {
        Configuration conf = new Configuration(false);
        conf.setStrings(JOB_OUTPUT_TABLE_NAMES, "shard", "shardIndex", "noAggTable");
        conf.setBoolean("noAggTable" + USE_AGGREGATOR_PROPERTY, false);
        conf.setInt(AbstractCrossEventCombiningContextWriter.EAGER_FOLD_THRESHOLD, 3);
        conf.setClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, InlineCombiningContextWriter.class, ContextWriter.class);
        conf.setClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, StreamingBulkContextWriter.class, ContextWriter.class);

        Map<String,Map<Integer,Map<String,String>>> combiners = new HashMap<>();
        Map<String,String> uidOpts = new HashMap<>();
        uidOpts.put(ITERATOR_CLASS_MARKER, GlobalIndexUidAggregator.class.getName());
        combiners.put("shardIndex", Map.of(1, uidOpts));
        mockTableConfigUtil(combiners);

        List<BulkIngestKey> writtenKeys = new ArrayList<>();
        List<Value> writtenValues = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = mockBulkContext(conf, writtenKeys, writtenValues);

        EventStagingContextWriter<BulkIngestKey,Value> pipeline = new EventStagingContextWriter<>();
        pipeline.setup(conf, false);

        BulkIngestKey idxKey = new BulkIngestKey(new Text("shardIndex"), new Key("term", "FIELD", "20260101_0\0type", "", 100L));
        BulkIngestKey shardKey = new BulkIngestKey(new Text("shard"), new Key("20260101_0", "type\0uid1", "F\0v", "", 100L));
        BulkIngestKey noAggKey = new BulkIngestKey(new Text("noAggTable"), new Key("dupRow", "cf", "cq", "", 100L));
        Value dupVal = new Value("same".getBytes(StandardCharsets.UTF_8));

        // Event 1
        pipeline.write(shardKey, new Value("doc".getBytes(StandardCharsets.UTF_8)), ctx);
        pipeline.write(idxKey, uidValue("uid1"), ctx);
        pipeline.write(noAggKey, dupVal, ctx);
        pipeline.commit(ctx);

        // shard (aggList empty) and noAggTable (useAggregators=false) bypassed immediately on commit;
        // shardIndex remains buffered in Tier 2 across event commits!
        assertEquals(2, writtenKeys.size());
        assertEquals(shardKey, writtenKeys.get(0));
        assertEquals(noAggKey, writtenKeys.get(1));

        // Event 2 + Event 3 (triggers eager fold at threshold 3!) + Event 4
        pipeline.write(idxKey, uidValue("uid2"), ctx);
        pipeline.write(noAggKey, dupVal, ctx); // identical (K,V) must NOT be dropped!
        pipeline.commit(ctx);

        pipeline.write(idxKey, uidValue("uid3"), ctx);
        pipeline.commit(ctx);

        pipeline.write(idxKey, uidValue("uid4"), ctx);
        pipeline.commit(ctx);

        // Event 5 rolls back — must NOT affect prior 4 committed shardIndex UIDs
        pipeline.write(idxKey, uidValue("uid_rolled_back"), ctx);
        pipeline.rollback();
        pipeline.commit(ctx);

        // Flush on cleanup emits the single combined shardIndex key containing uid1..uid4
        pipeline.cleanup(ctx);

        assertEquals(4, writtenKeys.size()); // shard + noAgg(1) + noAgg(2) + combined shardIndex
        assertEquals(noAggKey, writtenKeys.get(2));
        assertEquals(idxKey, writtenKeys.get(3));

        Uid.List parsed = Uid.List.parseFrom(writtenValues.get(3).get());
        assertEquals(4, parsed.getCOUNT());
        assertTrue(parsed.getUIDList().containsAll(List.of("uid1", "uid2", "uid3", "uid4")));
        assertFalse(parsed.getUIDList().contains("uid_rolled_back"));
    }

    @Test
    public void inlineCombiningInstanceScopedTableCacheAndCountersBeforeClose() throws Exception {
        Map<String,Map<Integer,Map<String,String>>> combiners = new HashMap<>();
        Map<String,String> sumOpts = new HashMap<>();
        sumOpts.put(ITERATOR_CLASS_MARKER, ConcatCombiner.class.getName());
        combiners.put("cachedTable", Map.of(1, sumOpts));
        mockTableConfigUtil(combiners);

        // Instance 1 configures cachedTable limit = 2
        Configuration conf1 = new Configuration(false);
        conf1.setStrings(JOB_OUTPUT_TABLE_NAMES, "cachedTable", "otherTable");
        conf1.setInt("cachedTable" + AbstractCrossEventCombiningContextWriter.TABLES_TO_CACHE_SUFFIX, 2);
        conf1.set(InlineCombiningContextWriter.COMBINE_SCOPE, InlineCombiningContextWriter.CombineScope.CACHED_TABLES_ONLY.name());
        conf1.setClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, StreamingBulkContextWriter.class, ContextWriter.class);

        List<BulkIngestKey> out1 = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx1 = mockBulkContext(conf1, out1, new ArrayList<>());

        InlineCombiningContextWriter<BulkIngestKey,Value> w1 = new InlineCombiningContextWriter<>();
        w1.setup(conf1, false);
        w1.write(new BulkIngestKey(new Text("cachedTable"), new Key("r1")), new Value("a".getBytes(StandardCharsets.UTF_8)), ctx1);
        w1.write(new BulkIngestKey(new Text("cachedTable"), new Key("r2")), new Value("b".getBytes(StandardCharsets.UTF_8)), ctx1);
        // Hit table cap of 2 -> flushed
        assertEquals(2, out1.size());
        assertEquals(1L, ctx1.getCounter(AbstractCrossEventCombiningContextWriter.FLUSHED_BUFFER_COUNTER, "cachedTable").getValue());
        assertEquals(2L, ctx1.getCounter(AbstractCrossEventCombiningContextWriter.FLUSHED_BUFFER_TOTAL, "cachedTable").getValue());

        w1.write(new BulkIngestKey(new Text("cachedTable"), new Key("r3")), new Value("c".getBytes(StandardCharsets.UTF_8)), ctx1);
        w1.cleanup(ctx1);
        assertEquals(3, out1.size());
        assertEquals(2L, ctx1.getCounter(AbstractCrossEventCombiningContextWriter.FLUSHED_BUFFER_COUNTER, "cachedTable").getValue());
        assertEquals(3L, ctx1.getCounter(AbstractCrossEventCombiningContextWriter.FLUSHED_BUFFER_TOTAL, "cachedTable").getValue());

        // Instance 2 has NO table cache config -> must NOT inherit cachedTable from Instance 1 (no static leak!)
        Configuration conf2 = new Configuration(false);
        conf2.setStrings(JOB_OUTPUT_TABLE_NAMES, "cachedTable");
        conf2.set(InlineCombiningContextWriter.COMBINE_SCOPE, InlineCombiningContextWriter.CombineScope.CACHED_TABLES_ONLY.name());
        conf2.setClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, StreamingBulkContextWriter.class, ContextWriter.class);

        List<BulkIngestKey> out2 = new ArrayList<>();
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx2 = mockBulkContext(conf2, out2, new ArrayList<>());

        InlineCombiningContextWriter<BulkIngestKey,Value> w2 = new InlineCombiningContextWriter<>();
        w2.setup(conf2, false);
        BulkIngestKey same = new BulkIngestKey(new Text("cachedTable"), new Key("r1"));
        w2.write(same, new Value("x".getBytes(StandardCharsets.UTF_8)), ctx2);
        w2.write(same, new Value("x".getBytes(StandardCharsets.UTF_8)), ctx2);
        // Emitted immediately and verbatim without dropping duplicates!
        assertEquals(2, out2.size());
        w2.cleanup(ctx2);
    }

    @Test
    public void crossEventAggregatingSupportsLiveMapOnlySingleStage() throws Exception {
        Configuration conf = new Configuration(false);
        conf.setStrings(JOB_OUTPUT_TABLE_NAMES, "edge");
        conf.setClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, CrossEventAggregatingContextWriter.class, ContextWriter.class);
        conf.setClass(CrossEventAggregatingContextWriter.CONTEXT_WRITER_CLASS, StreamingLiveContextWriter.class, ContextWriter.class);

        Map<String,Map<Integer,Map<String,String>>> combiners = new HashMap<>();
        Map<String,String> opts = new HashMap<>();
        opts.put(ITERATOR_CLASS_MARKER, ConcatCombiner.class.getName());
        combiners.put("edge", Map.of(1, opts));
        mockTableConfigUtil(combiners);

        List<Text> tables = new ArrayList<>();
        List<Mutation> mutations = new ArrayList<>();
        TaskInputOutputContext<?,?,Text,Mutation> ctx = mockLiveContext(conf, tables, mutations);

        EventStagingContextWriter<Text,Mutation> pipeline = new EventStagingContextWriter<>();
        pipeline.setup(conf, true);

        BulkIngestKey edgeKey = new BulkIngestKey(new Text("edge"), new Key("src\0sink", "cf", "cq", new ColumnVisibility("A"), 10L));
        pipeline.write(edgeKey, new Value("1".getBytes(StandardCharsets.UTF_8)), ctx);
        pipeline.commit(ctx);
        pipeline.write(edgeKey, new Value("2".getBytes(StandardCharsets.UTF_8)), ctx);
        pipeline.commit(ctx);

        // Still buffered cross-event until cleanup/flush
        assertEquals(0, mutations.size());
        pipeline.cleanup(ctx);

        assertEquals(1, mutations.size());
        assertEquals("12", new String(mutations.get(0).getUpdates().get(0).getValue(), StandardCharsets.UTF_8));
        assertEquals(1L, ctx.getCounter("CB Insert", "edge").getValue());
        assertEquals(1L, ctx.getCounter(IngestOutput.MERGED_VALUE).getValue());
    }

    @Test
    public void tieredSpillingSortedDoesNotSpillPerEventAndHandlesEmptyMissingWorkDir() throws Exception {
        File tmpBase = File.createTempFile("tiered-spill-test", "");
        tmpBase.delete();
        File missingWorkDir = new File(tmpBase, "does-not-exist-yet");

        try {
            // Empty cleanup when workDir doesn't exist must NOT throw FileNotFoundException
            Configuration emptyConf = new Configuration(false);
            emptyConf.set(TieredSpillingSortedContextWriter.WORK_DIR, missingWorkDir.getAbsolutePath());
            List<BulkIngestKey> emptyOut = new ArrayList<>();
            TaskInputOutputContext<?,?,BulkIngestKey,Value> emptyCtx = mockBulkContext(emptyConf, emptyOut, new ArrayList<>());
            TieredSpillingSortedContextWriter emptyWriter = new TieredSpillingSortedContextWriter();
            emptyWriter.setup(emptyConf, false);
            emptyWriter.cleanup(emptyCtx);
            assertEquals(0, emptyOut.size());

            // Multi-event commit behind EventStagingContextWriter must NOT create 1 RFile per event
            Configuration conf = new Configuration(false);
            conf.set(TieredSpillingSortedContextWriter.WORK_DIR, missingWorkDir.getAbsolutePath());
            conf.setInt(TieredSpillingSortedContextWriter.SPILLING_MAX_ENTRIES, 3);
            conf.setClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, TieredSpillingSortedContextWriter.class, ContextWriter.class);

            List<BulkIngestKey> sortedOut = new ArrayList<>();
            TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = mockBulkContext(conf, sortedOut, new ArrayList<>());

            EventStagingContextWriter<BulkIngestKey,Value> pipeline = new EventStagingContextWriter<>();
            pipeline.setup(conf, false);

            pipeline.write(new BulkIngestKey(new Text("t1"), new Key("d")), new Value(), ctx);
            pipeline.commit(ctx);
            pipeline.write(new BulkIngestKey(new Text("t1"), new Key("b")), new Value(), ctx);
            pipeline.commit(ctx);
            // Still < 3 entries -> NO spill files created yet!
            assertFalse(missingWorkDir.exists(), "Per-event commit must not trigger spill");

            pipeline.write(new BulkIngestKey(new Text("t1"), new Key("c")), new Value(), ctx);
            pipeline.commit(ctx);
            // Reached threshold 3 -> 1 spill file created
            assertTrue(missingWorkDir.exists());

            pipeline.write(new BulkIngestKey(new Text("t1"), new Key("a")), new Value(), ctx);
            pipeline.commit(ctx);
            pipeline.cleanup(ctx);

            assertEquals(4, sortedOut.size());
            assertEquals("a", sortedOut.get(0).getKey().getRow().toString());
            assertEquals("b", sortedOut.get(1).getKey().getRow().toString());
            assertEquals("c", sortedOut.get(2).getKey().getRow().toString());
            assertEquals("d", sortedOut.get(3).getKey().getRow().toString());
        } finally {
            deleteRecursive(tmpBase);
        }
    }

    private void mockTableConfigUtil(Map<String,Map<Integer,Map<String,String>>> combiners) {
        tcuConstruction = Mockito.mockConstruction(TableConfigurationUtil.class, (mock, context) -> {
            Mockito.when(mock.getTableCombiners(Mockito.anyString())).thenAnswer(inv -> combiners.get(inv.getArgument(0)));
            Mockito.when(mock.getTableAggregators(Mockito.anyString())).thenReturn(null);
        });
    }

    private Value uidValue(String uid) {
        return new Value(Uid.List.newBuilder().setIGNORE(false).setCOUNT(1).addUID(uid).build().toByteArray());
    }

    @SuppressWarnings("unchecked")
    private TaskInputOutputContext<?,?,BulkIngestKey,Value> mockBulkContext(Configuration conf, List<BulkIngestKey> outKeys, List<Value> outValues)
                    throws Exception {
        StandaloneStatusReporter reporter = new StandaloneStatusReporter();
        StandaloneTaskAttemptContext<?,?,BulkIngestKey,Value> backing = new StandaloneTaskAttemptContext<>(conf, reporter);
        TaskInputOutputContext<?,?,BulkIngestKey,Value> ctx = Mockito.mock(TaskInputOutputContext.class);
        Mockito.lenient().when(ctx.getConfiguration()).thenReturn(conf);
        Mockito.lenient().when(ctx.getTaskAttemptID()).thenReturn(new TaskAttemptID());
        Mockito.lenient().when(ctx.getCounter(Mockito.any(Enum.class))).thenAnswer(inv -> backing.getCounter((Enum<?>) inv.getArgument(0)));
        Mockito.lenient().when(ctx.getCounter(Mockito.anyString(), Mockito.anyString()))
                        .thenAnswer(inv -> backing.getCounter((String) inv.getArgument(0), (String) inv.getArgument(1)));
        Mockito.lenient().doAnswer(inv -> {
            outKeys.add(inv.getArgument(0));
            outValues.add(inv.getArgument(1));
            return null;
        }).when(ctx).write(Mockito.any(BulkIngestKey.class), Mockito.any(Value.class));
        return ctx;
    }

    @SuppressWarnings("unchecked")
    private TaskInputOutputContext<?,?,Text,Mutation> mockLiveContext(Configuration conf, List<Text> outTables, List<Mutation> outMutations) throws Exception {
        Map<String,Counter> counters = new HashMap<>();
        TaskInputOutputContext<?,?,Text,Mutation> ctx = Mockito.mock(TaskInputOutputContext.class);
        Mockito.lenient().when(ctx.getConfiguration()).thenReturn(conf);
        Mockito.lenient().when(ctx.getTaskAttemptID()).thenReturn(new TaskAttemptID());
        Mockito.lenient().when(ctx.getCounter(Mockito.any(Enum.class)))
                        .thenAnswer(inv -> counters.computeIfAbsent(inv.getArgument(0).toString(), k -> new GenericCounter()));
        Mockito.lenient().when(ctx.getCounter(Mockito.anyString(), Mockito.anyString()))
                        .thenAnswer(inv -> counters.computeIfAbsent(inv.getArgument(0) + ":" + inv.getArgument(1), k -> new GenericCounter()));
        Mockito.lenient().doAnswer(inv -> {
            outTables.add(inv.getArgument(0));
            outMutations.add(inv.getArgument(1));
            return null;
        }).when(ctx).write(Mockito.any(Text.class), Mockito.any(Mutation.class));
        return ctx;
    }

    private void deleteRecursive(File f) {
        if (f == null || !f.exists()) {
            return;
        }
        if (f.isDirectory()) {
            File[] children = f.listFiles();
            if (children != null) {
                for (File child : children) {
                    deleteRecursive(child);
                }
            }
        }
        f.delete();
    }

    public static class ConcatCombiner extends Combiner {
        @Override
        public void init(SortedKeyValueIterator<Key,Value> source, Map<String,String> options, IteratorEnvironment env) throws IOException {}

        @Override
        public Value reduce(Key key, Iterator<Value> iter) {
            StringBuilder sb = new StringBuilder();
            iter.forEachRemaining(v -> sb.append(v.toString()));
            return new Value(sb.toString().getBytes(StandardCharsets.UTF_8));
        }
    }
}
