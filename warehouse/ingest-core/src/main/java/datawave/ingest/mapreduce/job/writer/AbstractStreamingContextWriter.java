package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.Collection;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.data.ByteSequence;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;

import com.google.common.collect.Multimap;

import datawave.ingest.data.config.ingest.BaseIngestHelper;
import datawave.ingest.mapreduce.job.BulkIngestCounters;
import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.ConstraintChecker;
import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.mapreduce.job.statsd.StatsDHelper;

/**
 * Base class for zero-buffering, order-preserving streaming {@link ContextWriter} sinks.
 * <p>
 * Unlike the legacy {@link AbstractContextWriter}, this class does not maintain an internal {@code ArrayListMultimap} cache and emits entries directly in
 * arrival order via {@link #writeEntry(BulkIngestKey, Value, TaskInputOutputContext)}. This eliminates per-key multimap allocations and per-key {@code commit}
 * calls in MapReduce combiners, reducers, and mapper tails while preserving exact sort order for RFile output formatters.
 * <p>
 * Visibility constraints remain enabled by default for standalone callers, and can be suppressed via {@link #setup(Configuration, boolean, boolean)} when an
 * upstream writer or mapper has already checked constraints. {@link StatsDHelper} is initialized lazily only when table or context-writer counters are active.
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public abstract class AbstractStreamingContextWriter<OK,OV> extends StatsDHelper implements StreamingContextWriter<OK,OV> {

    private BulkIngestCounters counters = null;
    private String simpleClassName = null;
    private long count = 0;
    private ConstraintChecker constraintChecker = null;

    @Override
    public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {
        setup(conf, outputTableCounters, true);
    }

    @Override
    public void setup(Configuration conf, boolean outputTableCounters, boolean checkConstraints) throws IOException, InterruptedException {
        this.counters = null;
        this.simpleClassName = null;
        this.count = 0;
        this.constraintChecker = null;

        if (outputTableCounters) {
            counters = new BulkIngestCounters(conf);
            boolean deleteMode = conf.getBoolean(BaseIngestHelper.INGEST_MODE_DELETE, false);
            Set<String> tables = TableConfigurationUtil.getJobOutputTableNames(conf);
            for (String table : tables) {
                counters.createCounter(table, deleteMode);
            }
        }
        if (conf.getBoolean(AbstractContextWriter.CONTEXT_WRITER_COUNTERS, false)) {
            simpleClassName = getClass().getSimpleName();
        }
        if (outputTableCounters || simpleClassName != null) {
            super.setup(conf);
        }
        if (checkConstraints) {
            ConstraintChecker checker = ConstraintChecker.create(conf);
            if (checker.isConfigured()) {
                this.constraintChecker = checker;
            }
        }
    }

    @Override
    public void write(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (constraintChecker != null) {
            constraintChecker.check(key.getTableName(), getVisibilityBytes(key.getKey()));
        }
        writeEntry(key, value, context);
        this.count++;
        if (counters != null) {
            counters.incrementCounter(key);
        }
    }

    @Override
    public void write(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        if (constraintChecker != null) {
            for (BulkIngestKey key : entries.keySet()) {
                constraintChecker.check(key.getTableName(), getVisibilityBytes(key.getKey()));
            }
        }
        for (Map.Entry<BulkIngestKey,Collection<Value>> entry : entries.asMap().entrySet()) {
            BulkIngestKey key = entry.getKey();
            Collection<Value> values = entry.getValue();
            for (Value value : values) {
                writeEntry(key, value, context);
            }
            int size = values.size();
            this.count += size;
            if (counters != null) {
                counters.incrementCounter(key, size);
            }
        }
    }

    /**
     * Emit a single validated key/value pair directly to the Hadoop context.
     *
     * @param key
     *            the key to write
     * @param value
     *            the value to write
     * @param context
     *            the Hadoop task context
     * @throws IOException
     *             if writing fails
     * @throws InterruptedException
     *             if interrupted
     */
    protected abstract void writeEntry(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException;

    @Override
    public void commit(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        // Streaming sink: entries are written directly on write(), nothing to flush.
    }

    @Override
    public void rollback() throws IOException, InterruptedException {
        // Streaming sink: no uncommitted buffer to roll back.
    }

    @Override
    public void cleanup(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (simpleClassName != null) {
            getCounter(context, "ContextWriter", simpleClassName).increment(this.count);
            this.count = 0;
        }
        if (counters != null) {
            counters.flush(getContext(context));
        }
        super.close();
    }

    static byte[] getVisibilityBytes(Key key) {
        ByteSequence vis = key.getColumnVisibilityData();
        if (vis.isBackedByArray() && vis.offset() == 0 && vis.length() == vis.getBackingArray().length) {
            return vis.getBackingArray();
        }
        return vis.toArray();
    }

    static long estimateEntryBytes(BulkIngestKey key, Value value) {
        long size = 64L;
        if (key != null) {
            if (key.getTableName() != null) {
                size += key.getTableName().getLength();
            }
            if (key.getKey() != null) {
                size += key.getKey().getSize();
            }
        }
        if (value != null) {
            size += value.getSize();
        }
        return size;
    }
}
