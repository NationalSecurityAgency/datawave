package datawave.ingest.mapreduce.job.count;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.InputSplit;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.RecordReader;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.input.CombineFileSplit;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;
import org.apache.hadoop.util.LineReader;

import com.google.common.primitives.ImmutableIntArray;
import com.google.common.primitives.ImmutableLongArray;

/** Deal consecutive tablet extents across map tasks so that shards from busy days can be scanned in parallel. */
public class TabletManifestInputFormat extends FileInputFormat<LongWritable,Text> {
    @Override
    public List<InputSplit> getSplits(JobContext context) throws IOException {
        List<InputSplit> splits = new ArrayList<>();
        int batchSize = NLineInputFormat.getNumLinesPerSplit(context);
        Configuration conf = context.getConfiguration();
        for (FileStatus manifest : listStatus(context)) {
            Path path = manifest.getPath();
            ImmutableLongArray.Builder starts = ImmutableLongArray.builder();
            ImmutableIntArray.Builder lengths = ImmutableIntArray.builder();
            try (LineReader reader = new LineReader(path.getFileSystem(conf).open(path), conf)) {
                long offset = 0;
                int consumed;
                Text line = new Text();
                while ((consumed = reader.readLine(line)) > 0) {
                    starts.add(offset);
                    lengths.add(line.getLength());
                    offset += consumed;
                }
            }
            addSplits(path, starts.build(), lengths.build(), batchSize, splits);
        }
        return splits;
    }

    private static void addSplits(Path manifest, ImmutableLongArray starts, ImmutableIntArray lengths, int batchSize, List<InputSplit> splits) {
        int tablets = starts.length();
        if (tablets == 0) {
            return;
        }
        int maps = 1 + (tablets - 1) / batchSize;
        for (int map = 0; map < maps; map++) {
            int count = 1 + (tablets - 1 - map) / maps;
            Path[] paths = new Path[count];
            Arrays.fill(paths, manifest);
            long[] offsets = new long[count];
            long[] sizes = new long[count];
            for (int i = 0; i < count; i++) {
                int tablet = map + i * maps;
                offsets[i] = starts.get(tablet);
                sizes[i] = lengths.get(tablet);
            }
            splits.add(new CombineFileSplit(paths, offsets, sizes, new String[0]));
        }
    }

    @Override
    public RecordReader<LongWritable,Text> createRecordReader(InputSplit split, TaskAttemptContext context) {
        return new ManifestReader();
    }

    // All ranges in a split belong to one manifest. Keep its stream open across tablets.
    private static class ManifestReader extends RecordReader<LongWritable,Text> {
        private final LongWritable offset = new LongWritable();
        private final Text line = new Text();
        private CombineFileSplit split;
        private FSDataInputStream input;
        private int next;

        @Override
        public void initialize(InputSplit inputSplit, TaskAttemptContext context) throws IOException {
            split = (CombineFileSplit) inputSplit;
            Path manifest = split.getPath(0);
            input = manifest.getFileSystem(context.getConfiguration()).open(manifest);
        }

        @Override
        public boolean nextKeyValue() throws IOException {
            if (next == split.getNumPaths()) {
                return false;
            }
            offset.set(split.getOffset(next));
            input.seek(offset.get());
            line.readWithKnownLength(input, Math.toIntExact(split.getLength(next)));
            next++;
            return true;
        }

        @Override
        public LongWritable getCurrentKey() {
            return offset;
        }

        @Override
        public Text getCurrentValue() {
            return line;
        }

        @Override
        public float getProgress() {
            return (float) next / split.getNumPaths();
        }

        @Override
        public void close() throws IOException {
            if (input != null) {
                input.close();
            }
        }
    }
}
