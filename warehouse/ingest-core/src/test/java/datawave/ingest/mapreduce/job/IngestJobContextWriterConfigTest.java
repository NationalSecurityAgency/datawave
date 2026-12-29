package datawave.ingest.mapreduce.job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.junit.jupiter.api.Test;

import datawave.ingest.mapreduce.EventMapper;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyAggregatingReducer;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyDedupeCombiner;
import datawave.ingest.mapreduce.job.writer.AbstractCrossEventCombiningContextWriter;
import datawave.ingest.mapreduce.job.writer.AggregatingContextWriter;
import datawave.ingest.mapreduce.job.writer.BulkContextWriter;
import datawave.ingest.mapreduce.job.writer.ContextWriter;
import datawave.ingest.mapreduce.job.writer.CrossEventAggregatingContextWriter;
import datawave.ingest.mapreduce.job.writer.DedupeContextWriter;
import datawave.ingest.mapreduce.job.writer.EventStagingContextWriter;
import datawave.ingest.mapreduce.job.writer.InlineCombiningContextWriter;
import datawave.ingest.mapreduce.job.writer.LiveContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingBulkContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingLiveContextWriter;
import datawave.ingest.mapreduce.job.writer.TableCachingContextWriter;

public class IngestJobContextWriterConfigTest {

    private static class TestableIngestJob extends IngestJob {
        void configure(boolean outputMutations, boolean useMapOnly, boolean useCombiner, boolean useInlineCombiner, boolean useLegacy,
                        Class<? extends Mapper> mapperClass) {
            this.outputMutations = outputMutations;
            this.useMapOnly = useMapOnly;
            this.useCombiner = useCombiner;
            this.useInlineCombiner = useInlineCombiner;
            this.useLegacyContextWriters = useLegacy;
            this.tableCounters = true;
            this.mapper = mapperClass;
        }

        void applyWriters(Job job) {
            configureContextWriters(job);
        }
    }

    @Test
    public void rejectsBulkMapOnly() throws Exception {
        TestableIngestJob ingestJob = new TestableIngestJob();
        ingestJob.configure(false, true, false, false, false, EventMapper.class);
        Job job = Job.getInstance(new Configuration(false));
        assertThrows(IllegalArgumentException.class, () -> ingestJob.applyWriters(job));
    }

    @Test
    public void bulkMrNoCombinerNoTableCache() throws Exception {
        TestableIngestJob ingestJob = new TestableIngestJob();
        ingestJob.configure(false, false, false, false, false, EventMapper.class);
        Job job = Job.getInstance(new Configuration(false));
        ingestJob.applyWriters(job);

        Configuration conf = job.getConfiguration();
        assertEquals(EventStagingContextWriter.class, conf.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertNull(job.getCombinerClass());
        assertEquals(BulkIngestKeyAggregatingReducer.class, job.getReducerClass());
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CLASS, null));
        assertFalse(conf.getBoolean(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CHECK_CONSTRAINTS, true));
    }

    @Test
    public void bulkMrNoCombinerWithTableCache() throws Exception {
        Configuration base = new Configuration(false);
        base.setInt("shardIndex" + AbstractCrossEventCombiningContextWriter.TABLES_TO_CACHE_SUFFIX, 10000);

        TestableIngestJob ingestJob = new TestableIngestJob();
        ingestJob.configure(false, false, false, false, false, EventMapper.class);
        Job job = Job.getInstance(base);
        ingestJob.applyWriters(job);

        Configuration conf = job.getConfiguration();
        assertEquals(EventStagingContextWriter.class, conf.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(InlineCombiningContextWriter.class, conf.getClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(InlineCombiningContextWriter.CombineScope.CACHED_TABLES_ONLY.name(), conf.get(InlineCombiningContextWriter.COMBINE_SCOPE));
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, null));
    }

    @Test
    public void bulkMrBothCombinersHaveNoPropertyCollision() throws Exception {
        TestableIngestJob ingestJob = new TestableIngestJob();
        ingestJob.configure(false, false, true, true, false, EventMapper.class);
        Job job = Job.getInstance(new Configuration(false));
        ingestJob.applyWriters(job);

        Configuration conf = job.getConfiguration();
        // Mapper inline combiner uses its own non-colliding property
        assertEquals(EventStagingContextWriter.class, conf.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(InlineCombiningContextWriter.class, conf.getClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(InlineCombiningContextWriter.CombineScope.ALL_TABLES.name(), conf.get(InlineCombiningContextWriter.COMBINE_SCOPE));
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, null));

        // MR Combiner keeps its own StreamingBulkContextWriter untouched!
        assertEquals(BulkIngestKeyDedupeCombiner.class, job.getCombinerClass());
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(BulkIngestKeyDedupeCombiner.CONTEXT_WRITER_CLASS, null));
        assertFalse(conf.getBoolean(BulkIngestKeyDedupeCombiner.CONTEXT_WRITER_CHECK_CONSTRAINTS, true));

        // MR Reducer
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CLASS, null));
    }

    @Test
    public void liveMrInlineCombiner() throws Exception {
        TestableIngestJob ingestJob = new TestableIngestJob();
        ingestJob.configure(true, false, false, true, false, EventMapper.class);
        Job job = Job.getInstance(new Configuration(false));
        ingestJob.applyWriters(job);

        Configuration conf = job.getConfiguration();
        assertEquals(BulkIngestKey.class, job.getMapOutputKeyClass());
        assertEquals(Value.class, job.getMapOutputValueClass());
        assertEquals(Text.class, job.getOutputKeyClass());
        assertEquals(Mutation.class, job.getOutputValueClass());
        assertEquals(InlineCombiningContextWriter.class, conf.getClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(StreamingBulkContextWriter.class, conf.getClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(StreamingLiveContextWriter.class, conf.getClass(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CLASS, null));
    }

    @Test
    public void liveMapOnlyCollapsesToSingleAggregatingStage() throws Exception {
        for (boolean comb : new boolean[] {false, true}) {
            for (boolean inline : new boolean[] {false, true}) {
                TestableIngestJob ingestJob = new TestableIngestJob();
                ingestJob.configure(true, true, comb, inline, false, EventMapper.class);
                Job job = Job.getInstance(new Configuration(false));
                ingestJob.applyWriters(job);

                Configuration conf = job.getConfiguration();
                assertEquals(Text.class, job.getMapOutputKeyClass());
                assertEquals(Mutation.class, job.getMapOutputValueClass());
                assertEquals(EventStagingContextWriter.class, conf.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
                assertEquals(CrossEventAggregatingContextWriter.class, conf.getClass(EventStagingContextWriter.CONTEXT_WRITER_CLASS, null));
                assertEquals(StreamingLiveContextWriter.class, conf.getClass(CrossEventAggregatingContextWriter.CONTEXT_WRITER_CLASS, null));
                assertTrue(conf.getBoolean(EventMapper.CONTEXT_WRITER_OUTPUT_TABLE_COUNTERS, false));
            }
        }
    }

    @Test
    public void nonEventMapperPreservesReducerConstraintChecks() throws Exception {
        TestableIngestJob ingestJob = new TestableIngestJob();
        ingestJob.configure(false, false, true, false, false, Mapper.class);
        Job job = Job.getInstance(new Configuration(false));
        ingestJob.applyWriters(job);

        Configuration conf = job.getConfiguration();
        assertTrue(conf.getBoolean(BulkIngestKeyDedupeCombiner.CONTEXT_WRITER_CHECK_CONSTRAINTS, false));
        assertTrue(conf.getBoolean(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CHECK_CONSTRAINTS, false));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void legacyFallbackPreservesOriginalClasses() throws Exception {
        // Bulk MR inline combiner legacy
        TestableIngestJob bulkJob = new TestableIngestJob();
        bulkJob.configure(false, false, false, true, true, EventMapper.class);
        Job job1 = Job.getInstance(new Configuration(false));
        bulkJob.applyWriters(job1);

        Configuration conf1 = job1.getConfiguration();
        assertTrue(conf1.getBoolean(ContextWriter.LEGACY_CONTEXT_WRITERS, false));
        assertEquals(DedupeContextWriter.class, conf1.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(TableCachingContextWriter.class, conf1.getClass(DedupeContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(BulkContextWriter.class, conf1.getClass(TableCachingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(BulkContextWriter.class, conf1.getClass(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CLASS, null));

        // Live mapOnly legacy via config property
        Configuration base2 = new Configuration(false);
        base2.setBoolean(ContextWriter.LEGACY_CONTEXT_WRITERS, true);
        TestableIngestJob liveJob = new TestableIngestJob();
        liveJob.configure(true, true, false, true, false, EventMapper.class);
        Job job2 = Job.getInstance(base2);
        liveJob.applyWriters(job2);

        Configuration conf2 = job2.getConfiguration();
        assertEquals(DedupeContextWriter.class, conf2.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(TableCachingContextWriter.class, conf2.getClass(DedupeContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(AggregatingContextWriter.class, conf2.getClass(TableCachingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(LiveContextWriter.class, conf2.getClass(AggregatingContextWriter.CONTEXT_WRITER_CLASS, null));
    }
}
