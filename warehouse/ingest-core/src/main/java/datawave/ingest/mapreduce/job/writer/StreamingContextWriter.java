package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;

import org.apache.hadoop.conf.Configuration;

/**
 * Marker interface for zero-buffering, order-preserving terminal {@link ContextWriter} sinks that emit directly to the underlying
 * {@link org.apache.hadoop.mapreduce.TaskInputOutputContext} on every {@code write(...)} call without internal caching or per-key {@code commit()} overhead.
 *
 * @param <OK>
 *            the output key type
 * @param <OV>
 *            the output value type
 */
public interface StreamingContextWriter<OK,OV> extends ContextWriter<OK,OV> {

    /**
     * Initialize this streaming context writer with explicit control over whether visibility constraints are checked.
     *
     * @param conf
     *            the configuration
     * @param outputTableCounters
     *            whether to output table counters
     * @param checkConstraints
     *            whether this writer should validate visibility constraints (can be {@code false} when an upstream writer or mapper already validated)
     * @throws IOException
     *             if initialization fails
     * @throws InterruptedException
     *             if interrupted
     */
    default void setup(Configuration conf, boolean outputTableCounters, boolean checkConstraints) throws IOException, InterruptedException {
        setup(conf, outputTableCounters);
    }
}
