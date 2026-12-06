package datawave.ingest.mapreduce.job.count;

import java.io.IOException;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Reducer;

/** Hash partitioning spreads a busy day across reducers. Sorted event identities keep each day's subtotal contiguous. */
public class FieldIndexCountReducer extends Reducer<Text,NullWritable,Text,LongWritable> {
    private final Text day = new Text();
    private long count;

    @Override
    protected void reduce(Text event, Iterable<NullWritable> duplicates, Context context) throws IOException, InterruptedException {
        if (day.getLength() == 0 || WritableComparator.compareBytes(day.getBytes(), 0, 8, event.getBytes(), 0, 8) != 0) {
            flush(context);
            day.set(event.getBytes(), 0, 8);
        }
        count++;
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        flush(context);
    }

    private void flush(Context context) throws IOException, InterruptedException {
        if (count > 0) {
            context.write(day, new LongWritable(count));
            count = 0;
        }
    }

    public static class DistinctCombiner extends Reducer<Text,NullWritable,Text,NullWritable> {
        @Override
        protected void reduce(Text event, Iterable<NullWritable> duplicates, Context context) throws IOException, InterruptedException {
            context.write(event, NullWritable.get());
        }
    }
}
