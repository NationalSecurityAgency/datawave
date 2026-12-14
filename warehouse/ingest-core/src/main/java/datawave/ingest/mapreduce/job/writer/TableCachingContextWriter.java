package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyDedupeCombiner;

/**
 * This is a caching context writer that will cache the entries for a table and will only actually flush entries once that cache is full. The cache will be
 * aggregated as the entries are received. This cache will cache values across calls to commit, which means that entries are aggregated across events (see
 * EventMapper contextWriter commit calls).
 *
 */
public class TableCachingContextWriter extends AbstractContextWriter<BulkIngestKey,Value> implements ChainedContextWriter<BulkIngestKey,Value> {

    // THe property used for to configure the next writer in the chain
    public static final String CONTEXT_WRITER_CLASS = "ingest.table.caching.context.writer.class";

    // The property used to determine whether we are outputting mutations or keys such that a default chained context writer can be configured
    public static final String MAPRED_OUTPUT_VALUE_CLASS = "mapreduce.job.output.value.class";

    // a counter to keep track of how often the buffer for a table gets fluhed
    public static final String FLUSHED_BUFFER_COUNTER = "TABLE_CACHE_FLUSHES";
    public static final String FLUSHED_BUFFER_TOTAL = "TABLE_CACHE_FLUSHED_ENTRIES";

    // This is the cache configuration
    private final Map<Text,Integer> tableCacheConf = new HashMap<>();

    // the tables to cache will be configured by setting a <tablename>.table.context.writer.cache property where the value is the max size of the cache in
    // entries
    public static final String TABLES_TO_CACHE_SUFFIX = ".table.context.writer.cache";

    private final Map<Text,TableCache> aggregatedCache = new HashMap<>();

    // This is the combiner used to aggregate values
    private final CachingContextWriter combinerCache = new CachingContextWriter();
    private final BulkIngestKeyDedupeCombiner<BulkIngestKey,Value> combiner = new BulkIngestKeyDedupeCombiner<BulkIngestKey,Value>() {
        @Override
        protected void setupContextWriter(Configuration conf) throws IOException {
            setContextWriter(combinerCache);
        }
    };

    // The chained context writer
    private ContextWriter<BulkIngestKey,Value> contextWriter;

    @Override
    public void configureChainedContextWriter(Configuration conf, Class<? extends ContextWriter<BulkIngestKey,Value>> contextWriterClass) {
        conf.setClass(CONTEXT_WRITER_CLASS, contextWriterClass, ContextWriter.class);
    }

    @Override
    public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {
        super.setup(conf, false);

        // Configure the combiner
        combiner.setup(conf);

        // get the tables to cache configuration
        for (Map.Entry<String,String> prop : conf) {
            if (prop.getKey().endsWith(TABLES_TO_CACHE_SUFFIX)) {
                String tableName = prop.getKey().substring(0, prop.getKey().length() - TABLES_TO_CACHE_SUFFIX.length());
                int maxCacheSize = Integer.parseInt(prop.getValue());
                tableCacheConf.put(new Text(tableName), maxCacheSize);
            }
        }

        // create and setup the chained context writer
        Class<ContextWriter<BulkIngestKey,Value>> contextWriterClass = null;
        if (Mutation.class.equals(conf.getClass(MAPRED_OUTPUT_VALUE_CLASS, null))) {
            contextWriterClass = (Class<ContextWriter<BulkIngestKey,Value>>) conf.getClass(CONTEXT_WRITER_CLASS, LiveContextWriter.class, ContextWriter.class);
        } else {
            contextWriterClass = (Class<ContextWriter<BulkIngestKey,Value>>) conf.getClass(CONTEXT_WRITER_CLASS, BulkContextWriter.class, ContextWriter.class);
        }
        try {
            contextWriter = contextWriterClass.getDeclaredConstructor().newInstance();
            contextWriter.setup(conf, outputTableCounters);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Failed to initialized " + contextWriterClass + " from property " + CONTEXT_WRITER_CLASS, e);
        } catch (Exception e) {
            throw new IOException("Failed to initialized " + contextWriterClass + " from property " + CONTEXT_WRITER_CLASS, e);
        }

    }

    @Override
    public void commit(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        super.commit(context);
        contextWriter.commit(context);
    }

    @Override
    protected void flush(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                    throws IOException, InterruptedException {
        Multimap<BulkIngestKey,Value> residual = HashMultimap.create();
        for (BulkIngestKey key : entries.keySet()) {
            Collection<Value> values = entries.get(key);
            if (tableCacheConf.containsKey(key.getTableName())) {
                cache(key, values, context);
            } else {
                residual.putAll(key, values);
            }
        }
        if (!residual.isEmpty()) {
            contextWriter.write(residual, context);
        }
    }

    @Override
    public void rollback() throws IOException, InterruptedException {
        super.rollback();
        contextWriter.rollback();
    }

    @Override
    public void cleanup(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        super.cleanup(context);
        flushAll(context);
        contextWriter.cleanup(context);
    }

    private void flushAll(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        for (Map.Entry<Text,TableCache> table : aggregatedCache.entrySet()) {
            flushTable(table.getKey(), table.getValue(), context);
        }
        aggregatedCache.clear();
    }

    private void flushTable(Text name, TableCache table, TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        if (table.size() > 0) {
            getCounter(context, FLUSHED_BUFFER_TOTAL, name.toString()).increment(table.size());
            getCounter(context, FLUSHED_BUFFER_COUNTER, name.toString()).increment(1);
            contextWriter.write(table.output(), context);
        }
    }

    private void cache(BulkIngestKey key, Collection<Value> values, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                    throws IOException, InterruptedException {
        Text name = key.getTableName();
        TableCache table = aggregatedCache.computeIfAbsent(name, ignored -> new TableCache());
        Collection<Value> group = table.combine(key, values);
        if (group.size() > 1) {
            table.replace(key, reduceEntries(key, group, context));
        } else {
            table.entries.putAll(key, group);
        }

        if (table.size() >= tableCacheConf.get(name)) {
            flushTable(name, table, context);
            aggregatedCache.remove(name);
        }
    }

    /**
     * Group by the original key across commits. Timestamp deduplication can emit the same day key for several distinct millisecond groups. Retain the emitted
     * entries for those groups until flush.
     */
    private static final class TableCache {
        private final Multimap<BulkIngestKey,Value> entries = HashMultimap.create();
        private final Multimap<BulkIngestKey,Map.Entry<BulkIngestKey,Value>> rewritten = ArrayListMultimap.create();

        int size() {
            return entries.size() + rewritten.size();
        }

        Collection<Value> combine(BulkIngestKey key, Collection<Value> incoming) {
            Collection<Value> previous = entries.asMap().get(key);
            if (previous != null) {
                List<Value> group = new ArrayList<>(incoming.size() + previous.size());
                group.addAll(incoming);
                group.addAll(previous);
                return group;
            }
            Collection<Map.Entry<BulkIngestKey,Value>> outputs = rewritten.asMap().get(key);
            if (outputs == null) {
                return incoming;
            }
            // Timestamp deduplication keeps the first value, including one already selected in a previous commit.
            List<Value> group = new ArrayList<>(incoming.size() + outputs.size());
            for (Map.Entry<BulkIngestKey,Value> entry : outputs) {
                group.add(entry.getValue());
            }
            group.addAll(incoming);
            return group;
        }

        void replace(BulkIngestKey input, Multimap<BulkIngestKey,Value> reduced) {
            entries.keySet().remove(input);
            rewritten.keySet().remove(input);
            if (reduced.keySet().size() == 1 && reduced.containsKey(input)) {
                entries.putAll(reduced);
            } else {
                rewritten.putAll(input, reduced.entries());
            }
        }

        Multimap<BulkIngestKey,Value> output() {
            if (rewritten.isEmpty()) {
                return entries;
            }
            // Preserve both contributions even when distinct input groups emit identical key/value pairs.
            Multimap<BulkIngestKey,Value> output = ArrayListMultimap.create(entries);
            for (Map.Entry<BulkIngestKey,Value> entry : rewritten.values()) {
                output.put(entry.getKey(), entry.getValue());
            }
            return output;
        }
    }

    private Multimap<BulkIngestKey,Value> reduceEntries(BulkIngestKey key, Collection<Value> values, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                    throws IOException, InterruptedException {
        try {
            combiner.doReduce(key, values, context);
            return combinerCache.getEntries();
        } finally {
            combinerCache.reset();
        }
    }

    /** Collects the output of one call to the combiner. */
    private static class CachingContextWriter implements ContextWriter<BulkIngestKey,Value> {

        private Multimap<BulkIngestKey,Value> reduced = HashMultimap.create();

        Multimap<BulkIngestKey,Value> getEntries() {
            return reduced;
        }

        void reset() {
            // The caller owns the previous multimap.
            reduced = HashMultimap.create();
        }

        @Override
        public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {

        }

        @Override
        public void write(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
            reduced.put(key, value);
        }

        @Override
        public void write(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                        throws IOException, InterruptedException {
            reduced.putAll(entries);
        }

        @Override
        public void commit(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {

        }

        @Override
        public void rollback() throws IOException, InterruptedException {

        }

        @Override
        public void cleanup(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {

        }
    }
}
