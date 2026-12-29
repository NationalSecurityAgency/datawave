package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;

/**
 * Marker interface for Tier 2 cross-event buffered {@link ContextWriter} implementations (such as {@link InlineCombiningContextWriter},
 * {@link CrossEventAggregatingContextWriter}, and {@link TieredSpillingSortedContextWriter}).
 * <p>
 * When positioned downstream of a Tier 1 transactional buffer ({@link EventStagingContextWriter}), per-event {@code commit()} promotes validated entries via
 * {@code write(...)} without forcing a physical flush of this writer's cross-event state. Cross-event buffers flush only when capacity thresholds are reached,
 * when {@link #flush(org.apache.hadoop.mapreduce.TaskInputOutputContext)} is explicitly invoked, or during
 * {@link #cleanup(org.apache.hadoop.mapreduce.TaskInputOutputContext)}.
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public interface CrossEventContextWriter<OK,OV> extends ContextWriter<OK,OV> {

    /**
     * Initialize this cross-event context writer with explicit control over whether visibility constraints are checked.
     *
     * @param conf
     *            the configuration
     * @param outputTableCounters
     *            whether to output table counters
     * @param checkConstraints
     *            whether this writer should validate visibility constraints (can be {@code false} when an upstream staging writer already validated)
     * @throws IOException
     *             if initialization fails
     * @throws InterruptedException
     *             if interrupted
     */
    default void setup(Configuration conf, boolean outputTableCounters, boolean checkConstraints) throws IOException, InterruptedException {
        setup(conf, outputTableCounters);
    }
}
