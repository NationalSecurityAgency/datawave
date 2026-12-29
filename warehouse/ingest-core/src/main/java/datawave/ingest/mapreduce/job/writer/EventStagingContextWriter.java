package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Map;

import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.collect.Multimap;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.ConstraintChecker;
import datawave.ingest.mapreduce.job.statsd.StatsDHelper;
import datawave.ingest.metric.IngestProcess;

/**
 * Tier 1 transactional event-staging {@link ContextWriter}.
 * <p>
 * Decouples per-event transaction semantics ({@link #commit(TaskInputOutputContext)} / {@link #rollback()}) from downstream cross-event buffering and physical
 * flushing:
 * <ul>
 * <li>Stores uncommitted entries for the current event in flat parallel {@link ArrayList}s (no {@code Multimap} hashing overhead).</li>
 * <li>Validates visibility constraints eagerly during {@link #write} (fail-fast inside {@code EventMapper.processEvent()}) and suppresses redundant downstream
 * constraint checks when delegating to a {@link StreamingContextWriter} or {@link CrossEventContextWriter}.</li>
 * <li>{@link #rollback()} discards only the uncommitted entries of the current event without touching downstream cross-event caches.</li>
 * <li>{@link #commit(TaskInputOutputContext)} promotes staged entries downstream via {@code delegate.write(...)} without forcing a flush on
 * {@link CrossEventContextWriter} or {@link StreamingContextWriter} delegates.</li>
 * <li>Enforces bounded memory via {@link #STAGING_MAX_ENTRIES} and {@link #STAGING_MAX_BYTES}. When exceeded, either promotes early with explicit
 * {@link IngestProcess#EVENT_STAGING_OVERFLOW} / {@link IngestProcess#PARTIAL_ROLLBACK_LEAK} counters (default) or throws {@link EventStagingOverflowException}
 * when {@link #STAGING_FAIL_ON_OVERFLOW} is enabled.</li>
 * </ul>
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public class EventStagingContextWriter<OK,OV> extends StatsDHelper implements ChainedContextWriter<OK,OV> {

    private static final Logger log = LoggerFactory.getLogger(EventStagingContextWriter.class);

    public static final String CONTEXT_WRITER_CLASS = "ingest.event.staging.context.writer.class";
    public static final String MAPRED_OUTPUT_VALUE_CLASS = "mapreduce.job.output.value.class";

    public static final String STAGING_MAX_ENTRIES = "context.writer.staging.max.entries";
    public static final String STAGING_MAX_BYTES = "context.writer.staging.max.bytes";
    public static final String STAGING_FAIL_ON_OVERFLOW = "context.writer.staging.fail.on.overflow";

    public static final int DEFAULT_MAX_ENTRIES = 100_000;
    public static final long DEFAULT_MAX_BYTES = 64L * 1024L * 1024L;
    private static final int SHRINK_THRESHOLD = 4096;

    private ContextWriter<OK,OV> delegate;
    private final boolean delegateProvided;

    private ArrayList<BulkIngestKey> stagedKeys = new ArrayList<>();
    private ArrayList<Value> stagedValues = new ArrayList<>();
    private long stagedBytes = 0L;

    private int maxEntries = DEFAULT_MAX_ENTRIES;
    private long maxBytes = DEFAULT_MAX_BYTES;
    private boolean failOnOverflow = false;
    private boolean overflowedThisEvent = false;
    private long pendingPartialRollbackLeaks = 0L;

    private ConstraintChecker constraintChecker = null;
    private String simpleClassName = null;
    private long count = 0L;

    public EventStagingContextWriter() {
        this.delegate = null;
        this.delegateProvided = false;
    }

    public EventStagingContextWriter(ContextWriter<OK,OV> delegate) {
        if (delegate == null) {
            throw new IllegalArgumentException("Delegate context writer must not be null");
        }
        this.delegate = delegate;
        this.delegateProvided = true;
    }

    @Override
    public void configureChainedContextWriter(Configuration conf, Class<? extends ContextWriter<OK,OV>> contextWriterClass) {
        conf.setClass(CONTEXT_WRITER_CLASS, contextWriterClass, ContextWriter.class);
    }

    @SuppressWarnings("unchecked")
    @Override
    public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {
        this.stagedKeys = new ArrayList<>();
        this.stagedValues = new ArrayList<>();
        this.stagedBytes = 0L;
        this.overflowedThisEvent = false;
        this.pendingPartialRollbackLeaks = 0L;
        this.constraintChecker = null;
        this.simpleClassName = null;
        this.count = 0L;

        this.maxEntries = conf.getInt(STAGING_MAX_ENTRIES, DEFAULT_MAX_ENTRIES);
        this.maxBytes = conf.getLong(STAGING_MAX_BYTES, DEFAULT_MAX_BYTES);
        this.failOnOverflow = conf.getBoolean(STAGING_FAIL_ON_OVERFLOW, false);

        if (conf.getBoolean(AbstractContextWriter.CONTEXT_WRITER_COUNTERS, false)) {
            this.simpleClassName = getClass().getSimpleName();
            super.setup(conf);
        }

        ConstraintChecker checker = ConstraintChecker.create(conf);
        if (checker.isConfigured()) {
            this.constraintChecker = checker;
        }

        if (!delegateProvided) {
            Class<ContextWriter<OK,OV>> delegateClass;
            if (Mutation.class.equals(conf.getClass(MAPRED_OUTPUT_VALUE_CLASS, null))) {
                delegateClass = (Class<ContextWriter<OK,OV>>) conf.getClass(CONTEXT_WRITER_CLASS, StreamingLiveContextWriter.class, ContextWriter.class);
            } else {
                delegateClass = (Class<ContextWriter<OK,OV>>) conf.getClass(CONTEXT_WRITER_CLASS, StreamingBulkContextWriter.class, ContextWriter.class);
            }
            try {
                this.delegate = delegateClass.getDeclaredConstructor().newInstance();
            } catch (Exception e) {
                throw new IOException("Failed to initialize " + delegateClass + " from property " + CONTEXT_WRITER_CLASS, e);
            }
        }

        if (delegate instanceof StreamingContextWriter) {
            ((StreamingContextWriter<OK,OV>) delegate).setup(conf, outputTableCounters, false);
        } else if (delegate instanceof CrossEventContextWriter) {
            ((CrossEventContextWriter<OK,OV>) delegate).setup(conf, outputTableCounters, false);
        } else {
            delegate.setup(conf, outputTableCounters);
        }
    }

    /**
     * @return the downstream delegate context writer
     */
    public ContextWriter<OK,OV> getDelegate() {
        return delegate;
    }

    /**
     * Returns a {@link ContextWriter} target suitable for {@code MetricsService} that bypasses the per-event staging buffer (so mid-event metric flushes are
     * never lost on an unrelated event rollback) while still enforcing configured visibility constraints.
     *
     * @return a rollback-immune handle to the downstream delegate
     */
    public ContextWriter<OK,OV> getMetricsDelegate() {
        if (constraintChecker == null) {
            return delegate;
        }
        return new ConstraintCheckingBypassWriter<>(delegate, constraintChecker);
    }

    @Override
    public void write(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (constraintChecker != null) {
            constraintChecker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
        }

        long entryBytes = AbstractStreamingContextWriter.estimateEntryBytes(key, value);
        checkOverflowBeforeAdd(1, entryBytes, context);

        stagedKeys.add(key);
        stagedValues.add(value);
        stagedBytes += entryBytes;
        count++;
    }

    @Override
    public void write(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        if (constraintChecker != null) {
            for (BulkIngestKey key : entries.keySet()) {
                constraintChecker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
            }
        }

        for (Map.Entry<BulkIngestKey,Collection<Value>> entry : entries.asMap().entrySet()) {
            BulkIngestKey key = entry.getKey();
            for (Value value : entry.getValue()) {
                long entryBytes = AbstractStreamingContextWriter.estimateEntryBytes(key, value);
                checkOverflowBeforeAdd(1, entryBytes, context);
                stagedKeys.add(key);
                stagedValues.add(value);
                stagedBytes += entryBytes;
                count++;
            }
        }
    }

    private void checkOverflowBeforeAdd(int incomingCount, long incomingBytes, TaskInputOutputContext<?,?,OK,OV> context)
                    throws IOException, InterruptedException {
        boolean exceedsEntries = maxEntries > 0 && (stagedKeys.size() + incomingCount > maxEntries);
        boolean exceedsBytes = maxBytes > 0 && (stagedBytes + incomingBytes > maxBytes);
        if (!exceedsEntries && !exceedsBytes) {
            return;
        }

        if (failOnOverflow) {
            throw new EventStagingOverflowException(
                            String.format("Event staging buffer overflow (stagedEntries=%d, stagedBytes=%d, maxEntries=%d, maxBytes=%d)", stagedKeys.size(),
                                            stagedBytes, maxEntries, maxBytes));
        }

        if (!stagedKeys.isEmpty()) {
            promoteStagedEntries(context);
            if (!overflowedThisEvent) {
                overflowedThisEvent = true;
                log.warn("Event staging buffer exceeded limit (maxEntries={}, maxBytes={}); promoting entries early for memory safety", maxEntries, maxBytes);
                Counter c = getCounter(context, IngestProcess.EVENT_STAGING_OVERFLOW);
                if (c != null) {
                    c.increment(1);
                }
            }
        }
    }

    private void promoteStagedEntries(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        int size = stagedKeys.size();
        for (int i = 0; i < size; i++) {
            delegate.write(stagedKeys.get(i), stagedValues.get(i), context);
        }
        clearStagedBuffers();
    }

    private void clearStagedBuffers() {
        if (stagedKeys.size() > SHRINK_THRESHOLD) {
            stagedKeys = new ArrayList<>();
            stagedValues = new ArrayList<>();
        } else {
            stagedKeys.clear();
            stagedValues.clear();
        }
        stagedBytes = 0L;
    }

    private void flushPendingLeakCounter(TaskInputOutputContext<?,?,OK,OV> context) {
        if (pendingPartialRollbackLeaks > 0L && context != null) {
            Counter c = getCounter(context, IngestProcess.PARTIAL_ROLLBACK_LEAK);
            if (c != null) {
                c.increment(pendingPartialRollbackLeaks);
            }
            pendingPartialRollbackLeaks = 0L;
        }
    }

    @Override
    public void commit(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        flushPendingLeakCounter(context);
        overflowedThisEvent = false;
        if (!stagedKeys.isEmpty()) {
            promoteStagedEntries(context);
        }
        if (!(delegate instanceof CrossEventContextWriter) && !(delegate instanceof StreamingContextWriter)) {
            delegate.commit(context);
        }
    }

    @Override
    public void rollback() throws IOException, InterruptedException {
        count -= stagedKeys.size();
        clearStagedBuffers();
        if (overflowedThisEvent) {
            pendingPartialRollbackLeaks++;
            overflowedThisEvent = false;
            log.error("Rollback invoked after mid-event staging overflow; earlier entries from this event were already promoted downstream");
        }
        if (!(delegate instanceof CrossEventContextWriter) && !(delegate instanceof StreamingContextWriter)) {
            delegate.rollback();
        }
    }

    @Override
    public void flush(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        commit(context);
        delegate.flush(context);
    }

    @Override
    public void cleanup(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        commit(context);
        if (simpleClassName != null) {
            Counter c = getCounter(context, "ContextWriter", simpleClassName);
            if (c != null) {
                c.increment(this.count);
            }
            this.count = 0L;
        }
        super.close();
        delegate.cleanup(context);
    }

    /**
     * Exception thrown when {@link #STAGING_FAIL_ON_OVERFLOW} is enabled and an event exceeds staging limits.
     */
    public static class EventStagingOverflowException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public EventStagingOverflowException(String message) {
            super(message);
        }
    }

    /**
     * Lightweight wrapper used by {@link #getMetricsDelegate()} to enforce visibility constraints while bypassing the event staging buffer.
     */
    private static class ConstraintCheckingBypassWriter<OK,OV> implements ContextWriter<OK,OV> {

        private final ContextWriter<OK,OV> target;
        private final ConstraintChecker checker;

        ConstraintCheckingBypassWriter(ContextWriter<OK,OV> target, ConstraintChecker checker) {
            this.target = target;
            this.checker = checker;
        }

        @Override
        public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {
            // Target is already initialized by EventStagingContextWriter
        }

        @Override
        public void write(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
            checker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
            target.write(key, value, context);
        }

        @Override
        public void write(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
            if (entries == null || entries.isEmpty()) {
                return;
            }
            for (BulkIngestKey key : entries.keySet()) {
                checker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
            }
            target.write(entries, context);
        }

        @Override
        public void commit(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
            // No-op: metrics bypass staging
        }

        @Override
        public void rollback() throws IOException, InterruptedException {
            // No-op: metrics bypass staging
        }

        @Override
        public void flush(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
            target.flush(context);
        }

        @Override
        public void cleanup(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
            // Target cleanup is owned by EventStagingContextWriter
        }
    }
}
