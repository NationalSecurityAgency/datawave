package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.List;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;

import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyDedupeCombiner;

/**
 * Unified Tier 2 cross-event inline combining {@link ContextWriter}, replacing both {@link DedupeContextWriter} and {@link TableCachingContextWriter}.
 * <p>
 * Uses its own non-colliding downstream property ({@link #CONTEXT_WRITER_CLASS}) so it never overwrites Hadoop's MapReduce combiner output writer property
 * ({@link BulkIngestKeyDedupeCombiner#CONTEXT_WRITER_CLASS}).
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public class InlineCombiningContextWriter<OK,OV> extends AbstractCrossEventCombiningContextWriter<OK,OV> {

    public static final String CONTEXT_WRITER_CLASS = "ingest.inline.combining.context.writer.class";
    public static final String COMBINE_SCOPE = "ingest.inline.combining.scope";

    public enum CombineScope {
        /** Combine all tables with configured combiners across events (honoring per-table cache thresholds). */
        ALL_TABLES,
        /** Only combine/cache tables explicitly configured via {@code <tableName>.table.context.writer.cache}; bypass all others verbatim. */
        CACHED_TABLES_ONLY
    }

    private final BulkIngestKeyDedupeCombiner<OK,OV> combiner = new BulkIngestKeyDedupeCombiner<>();
    private CombineScope combineScope = CombineScope.ALL_TABLES;

    @Override
    protected String getDelegateProperty() {
        return CONTEXT_WRITER_CLASS;
    }

    @Override
    protected void setupCombinerState(Configuration conf) throws IOException, InterruptedException {
        String scopeVal = conf.get(COMBINE_SCOPE, CombineScope.ALL_TABLES.name());
        this.combineScope = CombineScope.valueOf(scopeVal.trim());
        combiner.setup(conf, false);
    }

    @Override
    protected boolean useAggregators(Text table) {
        return combiner.useAggregators(table);
    }

    @Override
    protected List<Combiner> getAggregators(Text table, Key key) {
        return combiner.getAggregators(table, key);
    }

    @Override
    protected boolean isCachedTablesOnly() {
        return combineScope == CombineScope.CACHED_TABLES_ONLY;
    }
}
