package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Counter;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.collect.Iterators;
import com.google.common.collect.Multimap;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.ConstraintChecker;
import datawave.ingest.mapreduce.job.statsd.StatsDHelper;
import datawave.ingest.metric.IngestOutput;
import datawave.ingest.table.aggregator.PropogatingCombiner;

/**
 * Base class for Tier 2 cross-event combining/aggregating {@link ContextWriter} implementations.
 * <p>
 * Accumulates committed keys across events in a bounded window ({@link #COMBINER_MAX_ENTRIES}, {@link #COMBINER_MAX_BYTES}, and optional per-table overrides
 * via {@code <tableName>.table.context.writer.cache}), eagerly folding hot keys every {@link #EAGER_FOLD_THRESHOLD} collisions, and bypassing tables without
 * configured combiners (e.g., {@code shard} {@code e}/{@code fi}/{@code d} entries) directly to the downstream writer so raw document payloads do not consume
 * heap or thrash the combining window.
 * <p>
 * Fixes all defects of the legacy {@link TableCachingContextWriter} / {@link DedupeContextWriter} / {@link AggregatingContextWriter} chain:
 * <ul>
 * <li>Instance-scoped {@code tableCacheConf} (no static JVM leak).</li>
 * <li>Zero {@code HashMultimap} usage (preserves duplicate values for non-aggregated tables).</li>
 * <li>No per-key {@code commit()} churn downstream.</li>
 * <li>Properly generic {@code <OK,OV>} across both bulk and live pipelines.</li>
 * <li>Closes {@link StatsDHelper} <em>after</em> flushing final table-cache counters in {@link #cleanup(TaskInputOutputContext)}.</li>
 * </ul>
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public abstract class AbstractCrossEventCombiningContextWriter<OK,OV> extends StatsDHelper
                implements ChainedContextWriter<OK,OV>, CrossEventContextWriter<OK,OV> {

    private static final Logger log = LoggerFactory.getLogger(AbstractCrossEventCombiningContextWriter.class);

    public static final String MAPRED_OUTPUT_VALUE_CLASS = "mapreduce.job.output.value.class";

    public static final String COMBINER_MAX_ENTRIES = "context.writer.combiner.max.entries";
    public static final String COMBINER_MAX_BYTES = "context.writer.combiner.max.bytes";
    public static final String EAGER_FOLD_THRESHOLD = "context.writer.combiner.eager.fold.threshold";
    public static final String DEDUPE_NON_AGGREGATED_TABLES = "context.writer.combiner.dedupe.non.aggregated.tables";

    @SuppressWarnings("deprecation")
    public static final String TABLES_TO_CACHE_SUFFIX = TableCachingContextWriter.TABLES_TO_CACHE_SUFFIX;
    @SuppressWarnings("deprecation")
    public static final String FLUSHED_BUFFER_COUNTER = TableCachingContextWriter.FLUSHED_BUFFER_COUNTER;
    @SuppressWarnings("deprecation")
    public static final String FLUSHED_BUFFER_TOTAL = TableCachingContextWriter.FLUSHED_BUFFER_TOTAL;

    public static final int DEFAULT_MAX_ENTRIES = 50_000;
    public static final long DEFAULT_MAX_BYTES = 64L * 1024L * 1024L;
    public static final int DEFAULT_EAGER_FOLD_THRESHOLD = 16;

    protected final Map<Text,Integer> tableCacheConf = new HashMap<>();
    private final Map<Text,TableBuffer> tableBuffers = new HashMap<>();

    protected ContextWriter<OK,OV> delegate = null;
    private ConstraintChecker constraintChecker = null;
    private String simpleClassName = null;
    private long count = 0L;

    private int maxEntries = DEFAULT_MAX_ENTRIES;
    private long maxBytes = DEFAULT_MAX_BYTES;
    private int eagerFoldThreshold = DEFAULT_EAGER_FOLD_THRESHOLD;
    private boolean dedupeNonAggregatedTables = false;

    private int totalBufferedEntries = 0;
    private long totalBufferedBytes = 0L;

    /**
     * @return the configuration property naming the downstream chained {@link ContextWriter}
     */
    protected abstract String getDelegateProperty();

    /**
     * Initialize the underlying table-aggregator/combiner lookup state.
     *
     * @param conf
     *            the configuration
     * @throws IOException
     *             if setup fails
     * @throws InterruptedException
     *             if interrupted
     */
    protected abstract void setupCombinerState(Configuration conf) throws IOException, InterruptedException;

    /**
     * Whether aggregation/deduplication is enabled for {@code table}.
     *
     * @param table
     *            the table name
     * @return true if enabled
     */
    protected abstract boolean useAggregators(Text table);

    /**
     * Look up configured {@link Combiner}s for {@code (table, key)} in priority order.
     *
     * @param table
     *            the table name
     * @param key
     *            the Accumulo key
     * @return list of combiners (empty if none configured)
     */
    protected abstract List<Combiner> getAggregators(Text table, Key key);

    /**
     * Whether this writer should only buffer tables explicitly configured in {@code <tableName>.table.context.writer.cache}.
     *
     * @return true to only cache explicitly configured tables
     */
    protected boolean isCachedTablesOnly() {
        return false;
    }

    /**
     * Whether duplicate non-combiner keys should be counted via {@link IngestOutput#DUPLICATE_KEY} (once per key) instead of
     * {@link IngestOutput#DUPLICATE_VALUE} (once per dropped value).
     *
     * @return true to emit {@link IngestOutput#DUPLICATE_KEY}
     */
    protected boolean countDuplicateKeysPerKey() {
        return false;
    }

    /**
     * Optional hook invoked for each incoming entry (e.g., verbose reducer counters).
     *
     * @param key
     *            the key
     * @param value
     *            the value
     * @param context
     *            the task context
     */
    protected void onEntryReceived(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) {
        // default no-op
    }

    /**
     * Checks whether {@code conf} configures at least one positive {@code <tableName>.table.context.writer.cache} property.
     *
     * @param conf
     *            the Hadoop configuration
     * @return true if any table cache is configured
     */
    public static boolean hasTableCacheConfiguration(Configuration conf) {
        for (Map.Entry<String,String> prop : conf) {
            if (prop.getKey().endsWith(TABLES_TO_CACHE_SUFFIX)) {
                try {
                    if (Integer.parseInt(prop.getValue().trim()) > 0) {
                        return true;
                    }
                } catch (NumberFormatException e) {
                    // ignore malformed entry here; logged during setup
                }
            }
        }
        return false;
    }

    @Override
    public void configureChainedContextWriter(Configuration conf, Class<? extends ContextWriter<OK,OV>> contextWriterClass) {
        conf.setClass(getDelegateProperty(), contextWriterClass, ContextWriter.class);
    }

    @Override
    public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {
        setup(conf, outputTableCounters, true);
    }

    @SuppressWarnings("unchecked")
    @Override
    public void setup(Configuration conf, boolean outputTableCounters, boolean checkConstraints) throws IOException, InterruptedException {
        this.tableCacheConf.clear();
        this.tableBuffers.clear();
        this.totalBufferedEntries = 0;
        this.totalBufferedBytes = 0L;
        this.constraintChecker = null;
        this.simpleClassName = null;
        this.count = 0L;

        this.maxEntries = conf.getInt(COMBINER_MAX_ENTRIES, DEFAULT_MAX_ENTRIES);
        this.maxBytes = conf.getLong(COMBINER_MAX_BYTES, DEFAULT_MAX_BYTES);
        this.eagerFoldThreshold = Math.max(2, conf.getInt(EAGER_FOLD_THRESHOLD, DEFAULT_EAGER_FOLD_THRESHOLD));
        this.dedupeNonAggregatedTables = conf.getBoolean(DEDUPE_NON_AGGREGATED_TABLES, false);

        for (Map.Entry<String,String> prop : conf) {
            if (prop.getKey().endsWith(TABLES_TO_CACHE_SUFFIX)) {
                String tableName = prop.getKey().substring(0, prop.getKey().length() - TABLES_TO_CACHE_SUFFIX.length());
                int tableMax = Integer.parseInt(prop.getValue().trim());
                if (tableMax > 0) {
                    tableCacheConf.put(new Text(tableName), tableMax);
                } else {
                    log.warn("Ignoring non-positive table cache size {} for {}", tableMax, prop.getKey());
                }
            }
        }

        if (conf.getBoolean(AbstractContextWriter.CONTEXT_WRITER_COUNTERS, false)) {
            this.simpleClassName = getClass().getSimpleName();
        }
        if (this.simpleClassName != null || !this.tableCacheConf.isEmpty()) {
            super.setup(conf);
        }
        if (checkConstraints) {
            ConstraintChecker checker = ConstraintChecker.create(conf);
            if (checker.isConfigured()) {
                this.constraintChecker = checker;
            }
        }

        setupCombinerState(conf);

        Class<ContextWriter<OK,OV>> delegateClass;
        if (Mutation.class.equals(conf.getClass(MAPRED_OUTPUT_VALUE_CLASS, null))) {
            delegateClass = (Class<ContextWriter<OK,OV>>) conf.getClass(getDelegateProperty(), StreamingLiveContextWriter.class, ContextWriter.class);
        } else {
            delegateClass = (Class<ContextWriter<OK,OV>>) conf.getClass(getDelegateProperty(), StreamingBulkContextWriter.class, ContextWriter.class);
        }
        try {
            this.delegate = delegateClass.getDeclaredConstructor().newInstance();
            if (this.delegate instanceof StreamingContextWriter) {
                ((StreamingContextWriter<OK,OV>) this.delegate).setup(conf, outputTableCounters, false);
            } else if (this.delegate instanceof CrossEventContextWriter) {
                ((CrossEventContextWriter<OK,OV>) this.delegate).setup(conf, outputTableCounters, false);
            } else {
                this.delegate.setup(conf, outputTableCounters);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Failed to initialize " + delegateClass + " from property " + getDelegateProperty(), e);
        } catch (Exception e) {
            throw new IOException("Failed to initialize " + delegateClass + " from property " + getDelegateProperty(), e);
        }
    }

    public ContextWriter<OK,OV> getDelegate() {
        return delegate;
    }

    @Override
    public void write(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (constraintChecker != null) {
            constraintChecker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
        }
        this.count++;
        bufferOrEmit(key, value, context);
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
                this.count++;
                bufferOrEmit(key, value, context);
            }
        }
    }

    private void bufferOrEmit(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        onEntryReceived(key, value, context);

        Text table = key.getTableName();
        if (!useAggregators(table)) {
            delegate.write(key, value, context);
            return;
        }

        boolean explicitlyCached = tableCacheConf.containsKey(table);
        if (isCachedTablesOnly() && !explicitlyCached) {
            delegate.write(key, value, context);
            return;
        }

        List<Combiner> aggList = getAggregators(table, key.getKey());
        if (aggList.isEmpty()) {
            if (!explicitlyCached && !dedupeNonAggregatedTables) {
                // Bypass non-combiner tables (e.g., shard e/fi/d) straight downstream to prevent OOM and window thrashing
                delegate.write(key, value, context);
                return;
            }

            TableBuffer tb = getOrCreateTableBuffer(table);
            if (tb.entries.putIfAbsent(key, value) == null) {
                long bytes = AbstractStreamingContextWriter.estimateEntryBytes(key, value);
                tb.entryCount++;
                tb.byteCount += bytes;
                totalBufferedEntries++;
                totalBufferedBytes += bytes;
            } else {
                if (countDuplicateKeysPerKey()) {
                    if (tb.duplicateKeys == null) {
                        tb.duplicateKeys = new HashSet<>();
                    }
                    if (tb.duplicateKeys.add(key)) {
                        incrementCounter(context, IngestOutput.DUPLICATE_KEY, 1);
                    }
                } else {
                    incrementCounter(context, IngestOutput.DUPLICATE_VALUE, 1);
                }
            }
        } else {
            TableBuffer tb = getOrCreateTableBuffer(table);
            Object existing = tb.entries.get(key);
            if (existing == null) {
                tb.entries.put(key, value);
                long bytes = AbstractStreamingContextWriter.estimateEntryBytes(key, value);
                tb.entryCount++;
                tb.byteCount += bytes;
                totalBufferedEntries++;
                totalBufferedBytes += bytes;
            } else if (existing instanceof Value) {
                if (eagerFoldThreshold <= 2) {
                    List<Value> pair = new ArrayList<>(2);
                    pair.add((Value) existing);
                    pair.add(value);
                    long oldValBytes = ((Value) existing).getSize();
                    Value folded = reduceValues(aggList, key.getKey(), pair, context);
                    tb.entries.put(key, folded);
                    long deltaBytes = folded.getSize() - oldValBytes;
                    tb.byteCount += deltaBytes;
                    totalBufferedBytes += deltaBytes;
                    incrementCounter(context, IngestOutput.MERGED_VALUE, aggList.size());
                } else {
                    List<Value> list = new ArrayList<>(Math.min(eagerFoldThreshold, 8));
                    list.add((Value) existing);
                    list.add(value);
                    tb.entries.put(key, list);
                    long valBytes = value.getSize();
                    tb.entryCount++;
                    tb.byteCount += valBytes;
                    totalBufferedEntries++;
                    totalBufferedBytes += valBytes;
                }
            } else {
                @SuppressWarnings("unchecked")
                List<Value> list = (List<Value>) existing;
                list.add(value);
                long valBytes = value.getSize();
                tb.entryCount++;
                tb.byteCount += valBytes;
                totalBufferedEntries++;
                totalBufferedBytes += valBytes;

                if (list.size() >= eagerFoldThreshold) {
                    long oldValBytes = 0L;
                    for (Value v : list) {
                        oldValBytes += v.getSize();
                    }
                    int collapsedEntries = list.size() - 1;
                    Value folded = reduceValues(aggList, key.getKey(), list, context);
                    tb.entries.put(key, folded);
                    long deltaBytes = folded.getSize() - oldValBytes;
                    tb.entryCount -= collapsedEntries;
                    tb.byteCount += deltaBytes;
                    totalBufferedEntries -= collapsedEntries;
                    totalBufferedBytes += deltaBytes;
                    incrementCounter(context, IngestOutput.MERGED_VALUE, aggList.size());
                }
            }
        }

        Integer tableLimit = tableCacheConf.get(table);
        if (tableLimit != null) {
            TableBuffer tb = tableBuffers.get(table);
            if (tb != null && tb.entries.size() >= tableLimit) {
                flushTable(table, context);
            }
        }
        if ((maxEntries > 0 && totalBufferedEntries >= maxEntries) || (maxBytes > 0 && totalBufferedBytes >= maxBytes)) {
            flush(context);
        }
    }

    private TableBuffer getOrCreateTableBuffer(Text table) {
        TableBuffer tb = tableBuffers.get(table);
        if (tb == null) {
            tb = new TableBuffer();
            // Copy Text key to protect against caller Text reuse
            tableBuffers.put(new Text(table), tb);
        }
        return tb;
    }

    protected Value reduceValues(List<Combiner> aggList, Key key, List<Value> values, TaskInputOutputContext<?,?,OK,OV> context) {
        Iterator<Value> valueItr = values.iterator();
        Value reducedValue = null;
        for (Combiner agg : aggList) {
            reducedValue = agg.reduce(key, valueItr);
            valueItr = Iterators.singletonIterator(reducedValue);
            if (context != null) {
                context.progress();
            }
            if (agg instanceof PropogatingCombiner) {
                ((PropogatingCombiner) agg).reset();
            }
        }
        return reducedValue;
    }

    private void flushTable(Text table, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        TableBuffer tb = tableBuffers.remove(table);
        if (tb == null || tb.entries.isEmpty()) {
            return;
        }
        totalBufferedEntries -= tb.entryCount;
        totalBufferedBytes -= tb.byteCount;
        if (totalBufferedEntries < 0) {
            totalBufferedEntries = 0;
        }
        if (totalBufferedBytes < 0) {
            totalBufferedBytes = 0L;
        }

        drainTableBuffer(table, tb, context);
    }

    private void drainTableBuffer(Text table, TableBuffer tb, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (tableCacheConf.containsKey(table) && context != null) {
            Counter totalCounter = getCounter(context, FLUSHED_BUFFER_TOTAL, table.toString());
            if (totalCounter != null) {
                totalCounter.increment(tb.entries.size());
            }
            Counter flushCounter = getCounter(context, FLUSHED_BUFFER_COUNTER, table.toString());
            if (flushCounter != null) {
                flushCounter.increment(1);
            }
        }

        for (Map.Entry<BulkIngestKey,Object> entry : tb.entries.entrySet()) {
            BulkIngestKey key = entry.getKey();
            Object valOrList = entry.getValue();
            if (valOrList instanceof Value) {
                delegate.write(key, (Value) valOrList, context);
            } else {
                @SuppressWarnings("unchecked")
                List<Value> list = (List<Value>) valOrList;
                List<Combiner> aggList = getAggregators(table, key.getKey());
                Value reduced = reduceValues(aggList, key.getKey(), list, context);
                delegate.write(key, reduced, context);
                incrementCounter(context, IngestOutput.MERGED_VALUE, aggList.size());
            }
            if (context != null) {
                context.progress();
            }
        }
    }

    private void incrementCounter(TaskInputOutputContext<?,?,OK,OV> context, IngestOutput metric, long amount) {
        if (context != null && amount > 0) {
            Counter c = context.getCounter(metric);
            if (c != null) {
                c.increment(amount);
            }
        }
    }

    @Override
    public void commit(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        // Cross-event Tier 2 writer: do NOT flush cross-event combining window on per-event commit.
        if (!(delegate instanceof CrossEventContextWriter) && !(delegate instanceof StreamingContextWriter)) {
            delegate.commit(context);
        }
    }

    @Override
    public void rollback() throws IOException, InterruptedException {
        // Cross-event Tier 2 writer only receives committed entries from Tier 1; do not discard prior committed events.
    }

    @Override
    public void flush(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        if (!tableBuffers.isEmpty()) {
            List<Map.Entry<Text,TableBuffer>> snapshot = new ArrayList<>(tableBuffers.entrySet());
            tableBuffers.clear();
            totalBufferedEntries = 0;
            totalBufferedBytes = 0L;
            for (Map.Entry<Text,TableBuffer> entry : snapshot) {
                if (!entry.getValue().entries.isEmpty()) {
                    drainTableBuffer(entry.getKey(), entry.getValue(), context);
                }
            }
        }
        delegate.flush(context);
    }

    @Override
    public void cleanup(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        // Flush all remaining cross-event entries BEFORE closing StatsD so final TABLE_CACHE_FLUSHES reach StatsD
        flush(context);
        if (simpleClassName != null && context != null) {
            Counter c = getCounter(context, "ContextWriter", simpleClassName);
            if (c != null) {
                c.increment(this.count);
            }
            this.count = 0L;
        }
        super.close();
        delegate.cleanup(context);
    }

    private static final class TableBuffer {
        final Map<BulkIngestKey,Object> entries = new HashMap<>();
        int entryCount = 0;
        long byteCount = 0L;
        Set<BulkIngestKey> duplicateKeys = null;
    }
}
