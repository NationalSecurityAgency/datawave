package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.List;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;

import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.IngestJob;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyAggregatingReducer;

/**
 * Tier 2 cross-event aggregating {@link ContextWriter} for {@code -mapOnly} live ingest, replacing {@link AggregatingContextWriter} (and collapsing the
 * redundant legacy {@code Dedupe -> TableCaching -> Aggregating} stack into a single bounded cross-event aggregating stage).
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public class CrossEventAggregatingContextWriter<OK,OV> extends AbstractCrossEventCombiningContextWriter<OK,OV> {

    public static final String CONTEXT_WRITER_CLASS = "ingest.cross.event.aggregating.context.writer.class";

    private final BulkIngestKeyAggregatingReducer<OK,OV> reducer = new BulkIngestKeyAggregatingReducer<>();
    private boolean verboseCounters = false;

    @Override
    protected String getDelegateProperty() {
        return CONTEXT_WRITER_CLASS;
    }

    @Override
    protected void setupCombinerState(Configuration conf) throws IOException, InterruptedException {
        reducer.setup(conf, false);
        this.verboseCounters = reducer.isVerboseCounters();
    }

    @Override
    protected boolean useAggregators(Text table) {
        return reducer.useAggregators(table);
    }

    @Override
    protected List<Combiner> getAggregators(Text table, Key key) {
        return reducer.getAggregators(table, key);
    }

    @Override
    protected boolean countDuplicateKeysPerKey() {
        return true;
    }

    @Override
    protected void onEntryReceived(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,OK,OV> context) {
        if (verboseCounters && context != null) {
            IngestJob.verboseCounters(context, "reducer", key, value);
        }
    }
}
