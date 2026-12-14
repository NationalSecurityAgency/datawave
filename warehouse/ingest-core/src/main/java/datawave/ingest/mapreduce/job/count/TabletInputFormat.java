package datawave.ingest.mapreduce.job.count;

import java.io.DataInput;
import java.io.DataOutput;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.accumulo.core.metadata.schema.TabletMetadata;
import org.apache.accumulo.core.metadata.schema.TabletsMetadata;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.Writable;
import org.apache.hadoop.mapreduce.InputFormat;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;

/** Plan only row extents at submission time. Hadoop distributes the serialized splits to the map tasks. */
public class TabletInputFormat extends InputFormat<NullWritable,KeyExtent> {
    static final String START_DAY = FieldIndexCountMapper.PREFIX + "startDay";
    static final String PLANNED_SPLITS = FieldIndexCountMapper.PREFIX + "plannedSplits";
    static final String END_DAY = FieldIndexCountMapper.PREFIX + "endDay";

    @Override
    public List<InputSplit> getSplits(JobContext job) throws IOException {
        List<InputSplit> splits = planSplits(job);
        job.getConfiguration().setInt(PLANNED_SPLITS, splits.size());
        return splits;
    }

    private static List<InputSplit> planSplits(JobContext job) throws IOException {
        Configuration conf = job.getConfiguration();
        TableId id = TableId.of(conf.get(TableScanIterators.TABLE_ID));
        String startDay = conf.get(START_DAY);
        // Tablet bounds are (previous, end]. Decimal shard numbers sort after the bare prefix and before ':'.
        Text previous = startDay == null ? null : new Text(startDay + "_");
        Text end = startDay == null ? null : new Text(conf.get(END_DAY) + "_:");
        List<KeyExtent> extents = new ArrayList<>();
        try (AccumuloClient client = FieldIndexCountJob.newClient(job);
                        TabletsMetadata tablets = TabletsMetadata.builder(client).forTable(id).overlapping(previous, end)
                                        .fetch(TabletMetadata.ColumnType.PREV_ROW).checkConsistency().build()) {
            for (TabletMetadata tablet : tablets) {
                KeyExtent extent = clip(tablet, previous, end);
                extents.add(extent);
                previous = extent.endRow();
                if (Objects.equals(previous, end)) {
                    return batch(extents, NLineInputFormat.getNumLinesPerSplit(job));
                }
            }
        }
        throw new IOException("Incomplete tablet metadata for " + id);
    }

    static KeyExtent clip(TabletMetadata tablet, Text previous, Text end) throws IOException {
        Text lower = tablet.getPrevEndRow();
        Text upper = tablet.getEndRow();
        if ((lower != null && (previous == null || lower.compareTo(previous) > 0)) || (upper != null && previous != null && upper.compareTo(previous) <= 0)) {
            throw new IOException("Gap in tablet metadata at " + tablet.getExtent());
        }
        return new KeyExtent(tablet.getExtent().tableId(), upper == null || (end != null && upper.compareTo(end) > 0) ? end : upper, previous);
    }

    static List<InputSplit> batch(List<KeyExtent> extents, int batchSize) {
        List<InputSplit> splits = new ArrayList<>();
        if (!extents.isEmpty()) {
            int maps = 1 + (extents.size() - 1) / batchSize;
            for (int map = 0; map < maps; map++) {
                ExtentSplit split = new ExtentSplit();
                for (int i = map; i < extents.size(); i += maps) {
                    split.extents.add(extents.get(i));
                }
                splits.add(split);
            }
        }
        return splits;
    }

    public static class ExtentSplit extends InputSplit implements Writable {
        private final List<KeyExtent> extents = new ArrayList<>();

        @Override
        public void write(DataOutput out) throws IOException {
            out.writeInt(extents.size());
            for (KeyExtent extent : extents) {
                extent.writeTo(out);
            }
        }

        @Override
        public void readFields(DataInput in) throws IOException {
            extents.clear();
            int size = in.readInt();
            for (int i = 0; i < size; i++) {
                extents.add(KeyExtent.readFrom(in));
            }
        }

        @Override
        public long getLength() {
            return extents.size();
        }

        @Override
        public String[] getLocations() {
            return new String[0];
        }
    }

    @Override
    public RecordReader<NullWritable,KeyExtent> createRecordReader(InputSplit input, TaskAttemptContext context) {
        return new RecordReader<>() {
            private List<KeyExtent> extents;
            private int index = -1;

            @Override
            public void initialize(InputSplit split, TaskAttemptContext task) {
                extents = ((ExtentSplit) split).extents;
            }

            @Override
            public boolean nextKeyValue() {
                return ++index < extents.size();
            }

            @Override
            public NullWritable getCurrentKey() {
                return NullWritable.get();
            }

            @Override
            public KeyExtent getCurrentValue() {
                return extents.get(index);
            }

            @Override
            public float getProgress() {
                return extents.isEmpty() ? 1 : Math.min(1f, (index + 1f) / extents.size());
            }

            @Override
            public void close() {}
        };
    }
}
