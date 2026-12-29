package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;

import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;

import datawave.ingest.mapreduce.job.BulkIngestKey;

/**
 * A zero-buffering streaming context writer that writes {@link BulkIngestKey} and {@link Value} directly to the Hadoop context in arrival order.
 */
public class StreamingBulkContextWriter extends AbstractStreamingContextWriter<BulkIngestKey,Value> {

    @Override
    protected void writeEntry(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,BulkIngestKey,Value> context)
                    throws IOException, InterruptedException {
        context.write(key, value);
    }
}
