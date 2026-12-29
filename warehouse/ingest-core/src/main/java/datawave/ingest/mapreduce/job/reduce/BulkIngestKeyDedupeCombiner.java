package datawave.ingest.mapreduce.job.reduce;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.util.Iterator;
import java.util.List;

import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.WritableUtils;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;

import com.google.common.collect.Iterators;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.writer.BulkContextWriter;
import datawave.ingest.mapreduce.job.writer.ContextWriter;
import datawave.ingest.mapreduce.job.writer.CrossEventContextWriter;
import datawave.ingest.mapreduce.job.writer.LiveContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingBulkContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingLiveContextWriter;
import datawave.ingest.metric.IngestOutput;
import datawave.ingest.table.aggregator.PropogatingCombiner;

public class BulkIngestKeyDedupeCombiner<K2,V2> extends AggregatingReducer<BulkIngestKey,Value,K2,V2> {

    public static final String CONTEXT_WRITER_CLASS = "ingest.dedupe.combiner.context.writer.class";
    public static final String CONTEXT_WRITER_OUTPUT_TABLE_COUNTERS = "ingest.dedupe.combiner.context.writer.output.table.counters";
    public static final String CONTEXT_WRITER_CHECK_CONSTRAINTS = "ingest.dedupe.combiner.context.writer.check.constraints";
    /** @deprecated Retained for backwards compatibility; no longer required since timestamp deduplication has been removed. */
    @Deprecated
    public static final String USING_COMBINER = "ingest.using.combiner";
    public static final String MAPRED_OUTPUT_VALUE_CLASS = "mapreduce.job.output.value.class";
    protected static final String COUNTER_CLASS_NAME = BulkIngestKeyDedupeCombiner.class.getSimpleName();

    private ContextWriter<K2,V2> contextWriter = null;
    private boolean streamingWriter = false;

    @Override
    public void setup(Configuration conf) throws IOException, InterruptedException {
        setup(conf, true);
    }

    /**
     * Setup this combiner, optionally skipping inner {@link ContextWriter} instantiation when used purely as a table-combiner lookup helper by inline writers.
     *
     * @param conf
     *            the configuration
     * @param initContextWriter
     *            whether to instantiate and setup the configured {@link ContextWriter}
     * @throws IOException
     *             if setup fails
     * @throws InterruptedException
     *             if interrupted
     */
    public void setup(Configuration conf, boolean initContextWriter) throws IOException, InterruptedException {
        super.setup(conf);

        if (initContextWriter) {
            setupContextWriter(conf);
        }
    }

    @SuppressWarnings({"unchecked", "deprecation"})
    protected void setupContextWriter(Configuration conf) throws IOException {
        boolean legacy = conf.getBoolean(ContextWriter.LEGACY_CONTEXT_WRITERS, false);
        Class<ContextWriter<K2,V2>> contextWriterClass;
        if (Mutation.class.equals(conf.getClass(MAPRED_OUTPUT_VALUE_CLASS, null))) {
            Class<? extends ContextWriter> defaultClass = legacy ? LiveContextWriter.class : StreamingLiveContextWriter.class;
            contextWriterClass = (Class<ContextWriter<K2,V2>>) conf.getClass(CONTEXT_WRITER_CLASS, defaultClass, ContextWriter.class);
        } else {
            Class<? extends ContextWriter> defaultClass = legacy ? BulkContextWriter.class : StreamingBulkContextWriter.class;
            contextWriterClass = (Class<ContextWriter<K2,V2>>) conf.getClass(CONTEXT_WRITER_CLASS, defaultClass, ContextWriter.class);
        }
        try {
            setContextWriter(contextWriterClass.getDeclaredConstructor().newInstance());
            boolean outputTableCounters = conf.getBoolean(CONTEXT_WRITER_OUTPUT_TABLE_COUNTERS, false);
            boolean checkConstraints = conf.getBoolean(CONTEXT_WRITER_CHECK_CONSTRAINTS, true);
            if (contextWriter instanceof StreamingContextWriter) {
                ((StreamingContextWriter<K2,V2>) contextWriter).setup(conf, outputTableCounters, checkConstraints);
            } else if (contextWriter instanceof CrossEventContextWriter) {
                ((CrossEventContextWriter<K2,V2>) contextWriter).setup(conf, outputTableCounters, checkConstraints);
            } else {
                contextWriter.setup(conf, outputTableCounters);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Failed to initialized " + contextWriterClass + " from property " + CONTEXT_WRITER_CLASS, e);
        } catch (Exception e) {
            throw new IOException("Failed to initialized " + contextWriterClass + " from property " + CONTEXT_WRITER_CLASS, e);
        }
    }

    @SuppressWarnings("unchecked")
    public void setContextWriter(ContextWriter<?,?> writer) {
        this.contextWriter = (ContextWriter<K2,V2>) writer;
        this.streamingWriter = (writer instanceof StreamingContextWriter);
    }

    public ContextWriter<K2,V2> getContextWriter() {
        return this.contextWriter;
    }

    @Override
    public void finish(TaskInputOutputContext<?,?,K2,V2> context) throws IOException, InterruptedException {
        super.finish(context);
        if (contextWriter != null) {
            contextWriter.cleanup(context);
        }
    }

    public void flush(TaskInputOutputContext<?,?,K2,V2> context) throws IOException, InterruptedException {
        if (contextWriter != null) {
            contextWriter.commit(context);
        }
    }

    /**
     * This method can be overwritten to write directly to the context if K2, V2 are BulkIngestKey, Value, or this method can translate to something else such
     * as Text, Mutation
     *
     * @param key
     *            a key
     * @param value
     *            a value
     * @param ctx
     *            the context
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    protected void writeBulkIngestKey(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,K2,V2> ctx) throws IOException, InterruptedException {
        contextWriter.write(key, value, ctx);
        if (!streamingWriter) {
            // Non-streaming writers may buffer unordered; commit per key to preserve sorted order
            contextWriter.commit(ctx);
        }
    }

    @Override
    public void doReduce(BulkIngestKey key, Iterable<Value> values, TaskInputOutputContext<?,?,K2,V2> ctx) throws IOException, InterruptedException {
        if (useAggregators(key.getTableName())) {

            List<Combiner> aggList = getAggregators(key.getTableName(), key.getKey());

            if (aggList.isEmpty()) {
                // If we have a key that matches on TableName, row, cf, cq, cv, timestamp then it is a duplicate
                boolean firstValue = true;
                int duplicates = 0;

                for (Value value : values) {
                    if (firstValue) {
                        writeBulkIngestKey(key, value, ctx);
                        firstValue = false;
                    } else {
                        duplicates++;
                    }
                    ctx.progress();
                }
                ctx.getCounter(IngestOutput.DUPLICATE_VALUE).increment(duplicates);
            } else {
                Iterator<Value> valueItr = values.iterator();

                Value reducedValue = null;

                long mergedValues = 0;
                for (Combiner agg : aggList) {

                    reducedValue = agg.reduce(key.getKey(), valueItr);

                    valueItr = Iterators.singletonIterator(reducedValue);

                    ctx.progress();

                    mergedValues++;

                    if (agg instanceof PropogatingCombiner) {
                        ((PropogatingCombiner) agg).reset();
                    }
                }

                writeBulkIngestKey(key, reducedValue, ctx);

                ctx.getCounter(IngestOutput.MERGED_VALUE).increment(mergedValues);
            }
        } else {
            for (Value value : values) {
                writeBulkIngestKey(key, value, ctx);
                ctx.progress();
            }
        }
        ctx.progress();
    }

    public static long bytesToLong(byte[] b) throws IOException {
        DataInputStream dis = new DataInputStream(new ByteArrayInputStream(b));
        return WritableUtils.readVLong(dis);
    }
}
