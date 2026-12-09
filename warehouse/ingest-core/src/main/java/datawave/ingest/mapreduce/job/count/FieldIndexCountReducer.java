package datawave.ingest.mapreduce.job.count;

import java.io.IOException;

import org.apache.accumulo.core.data.Key;
import org.apache.hadoop.io.ByteWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;

/** One reducer owns each shard day. Full event identities remain the sort and grouping keys. */
public class FieldIndexCountReducer extends Reducer<Text,ByteWritable,Key,LongWritable> {
    private final Text day = new Text();
    private long stored;
    private long both;
    private long oldOnly;
    private long newOnly;
    private boolean comparing;

    @Override
    protected void setup(Context context) {
        comparing = context.getConfiguration().get(AgeOffComparison.AS_OF) != null;
    }

    @Override
    protected void reduce(Text event, Iterable<ByteWritable> duplicates, Context context) throws IOException, InterruptedException {
        if (day.getLength() == 0 || WritableComparator.compareBytes(day.getBytes(), 0, 8, event.getBytes(), 0, 8) != 0) {
            flush(context);
            day.set(event.getBytes(), 0, 8);
        }
        stored++;
        if (comparing) {
            switch (union(duplicates)) {
                case AgeOffComparison.OLD | AgeOffComparison.NEW:
                    both++;
                    break;
                case AgeOffComparison.OLD:
                    oldOnly++;
                    break;
                case AgeOffComparison.NEW:
                    newOnly++;
                    break;
                default:
                    // Neither policy retains a field value for this event.
            }
        }
    }

    // Each policy retains the event if any of its FI entries survives.
    private static byte union(Iterable<ByteWritable> values) {
        byte mask = 0;
        for (ByteWritable value : values) {
            mask |= value.get();
        }
        return mask;
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        flush(context);
    }

    private void flush(Context context) throws IOException, InterruptedException {
        if (stored > 0) {
            String date = day.toString();
            context.write(new Key("count", date), new LongWritable(stored));
            if (comparing) {
                context.write(new Key("oldRetained", date), new LongWritable(both + oldOnly));
                context.write(new Key("newRetained", date), new LongWritable(both + newOnly));
                context.write(new Key("newlyExpired", date), new LongWritable(oldOnly));
                context.write(new Key("newlyRetained", date), new LongWritable(newOnly));
            }
            stored = both = oldOnly = newOnly = 0;
        }
    }

    public static class DayPartitioner extends Partitioner<Text,ByteWritable> {
        @Override
        public int getPartition(Text event, ByteWritable value, int partitions) {
            return Math.floorMod(WritableComparator.hashBytes(event.getBytes(), 8), partitions);
        }
    }

    public static class DistinctCombiner extends Reducer<Text,ByteWritable,Text,ByteWritable> {
        private final ByteWritable retained = new ByteWritable();

        @Override
        protected void reduce(Text event, Iterable<ByteWritable> duplicates, Context context) throws IOException, InterruptedException {
            retained.set(union(duplicates));
            context.write(event, retained);
        }
    }
}
