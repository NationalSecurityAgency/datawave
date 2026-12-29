package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;

import datawave.ingest.mapreduce.job.BulkIngestKey;

/**
 * A zero-buffering streaming context writer that converts each {@link BulkIngestKey} and {@link Value} into a table {@link Text} and {@link Mutation} and
 * writes it directly to the Hadoop context.
 */
public class StreamingLiveContextWriter extends AbstractStreamingContextWriter<Text,Mutation> {

    @Override
    protected void writeEntry(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,Text,Mutation> context) throws IOException, InterruptedException {
        context.write(key.getTableName(), getMutation(key.getKey(), value));
    }

    /**
     * Turn a key, value into a mutation.
     *
     * @param key
     *            a key
     * @param value
     *            a value
     * @return the mutation
     */
    protected Mutation getMutation(Key key, Value value) {
        Mutation m = new Mutation(key.getRow());
        if (key.isDeleted()) {
            m.putDelete(key.getColumnFamily(), key.getColumnQualifier(), new ColumnVisibility(key.getColumnVisibility()), key.getTimestamp());
        } else {
            m.put(key.getColumnFamily(), key.getColumnQualifier(), new ColumnVisibility(key.getColumnVisibility()), key.getTimestamp(), value);
        }
        return m;
    }
}
