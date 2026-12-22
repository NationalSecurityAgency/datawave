package datawave.ingest.mapreduce.job.count;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.accumulo.core.client.rfile.RFile;
import org.apache.accumulo.core.client.rfile.RFileWriter;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.LoadPlan;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileAlreadyExistsException;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.JobStatus;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.lib.output.FileOutputCommitter;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;

import com.fasterxml.jackson.core.type.TypeReference;

import datawave.ingest.mapreduce.job.BulkIngestMapFileLoader;

/** Reduce to task-attempt files, then hand one aggregated RFile to the bulk loader. */
public class FieldIndexCountOutputFormat extends SequenceFileOutputFormat<Key,LongWritable> {
    private static final String COUNTS = FieldIndexCountMapper.PREFIX + "countsTable";
    private static final String ROW = FieldIndexCountMapper.PREFIX + "resultRow";
    private static final String VISIBILITY = FieldIndexCountMapper.PREFIX + "outputVisibility";
    private static final String POLICIES = FieldIndexCountMapper.PREFIX + "policies";
    private static final String TIMESTAMP = FieldIndexCountMapper.PREFIX + "timestamp";
    private static final Text FILE_PROPERTIES = new Text(FieldIndexCountMapper.PREFIX + "countsFileProperties");
    private static final TypeReference<Map<String,String>> STRING_MAP = new TypeReference<>() {};
    private static final String RFILE = "counts.rf";

    static Path configure(Job job, String table, Map<String,String> tableProperties, String row, ColumnVisibility visibility, Map<String,String> policies,
                    long timestamp) throws IOException {
        Configuration conf = job.getConfiguration();
        conf.setBoolean(MRJobConfig.SETUP_CLEANUP_NEEDED, true);
        conf.setInt(FileOutputCommitter.FILEOUTPUTCOMMITTER_ALGORITHM_VERSION, 2);
        conf.set(COUNTS, table);
        // JSON preserves NUL row separators and the empty visibility through Hadoop configuration XML.
        conf.set(ROW, FieldIndexCountMapper.JSON.writeValueAsString(row));
        conf.set(VISIBILITY, FieldIndexCountMapper.JSON.writeValueAsString(visibility.getExpression()));
        conf.set(POLICIES, FieldIndexCountMapper.JSON.writeValueAsString(policies));
        conf.setLong(TIMESTAMP, timestamp);
        Map<String,String> fileProperties = new TreeMap<>();
        tableProperties.forEach((key, value) -> {
            if (key.startsWith("table.file.") || key.startsWith("table.crypto.")) {
                fileProperties.put(key, value);
            }
        });
        job.getCredentials().addSecretKey(FILE_PROPERTIES, FieldIndexCountMapper.JSON.writeValueAsBytes(fileProperties));
        Path base = new Path(conf.get(FieldIndexCountMapper.PREFIX + "bulkOutput", "/datawave/ingest/work"));
        Path bundle = base.getFileSystem(conf).makeQualified(new Path(base, "field-count-" + DigestUtils.sha256Hex(table + "\0" + row)));
        setOutputPath(job, new Path(bundle, "_subtotals-" + UUID.randomUUID()));
        setOutputName(job, "part");
        return bundle;
    }

    private static Path generating(JobContext job) {
        return getOutputPath(job).suffix(".pending");
    }

    // job.paths is required by the loader and stays in place until it finishes the import.
    // Exclusively creating it prevents two jobs from queuing different counts for the same observation.
    static boolean reserve(Job job) throws IOException {
        Path bundle = getOutputPath(job).getParent();
        FileSystem fs = bundle.getFileSystem(job.getConfiguration());
        try {
            fs.create(new Path(bundle, BulkIngestMapFileLoader.INPUT_FILES_MARKER), false).close();
        } catch (FileAlreadyExistsException e) {
            if (fs.exists(new Path(bundle, BulkIngestMapFileLoader.COMPLETE_FILE_MARKER))
                            || fs.exists(new Path(bundle, BulkIngestMapFileLoader.LOADING_FILE_MARKER))) {
                return false;
            }
            throw new IOException("Field count output is already in use. Check the job or loader status at " + bundle, e);
        }
        fs.create(generating(job), false).close();
        return true;
    }

    @Override
    public FileOutputCommitter getOutputCommitter(TaskAttemptContext context) throws IOException {
        return new FileOutputCommitter(getOutputPath(context), context) {
            @Override
            protected void commitJobInternal(JobContext job) throws IOException {
                Path subtotals = getOutputPath();
                Path bundle = subtotals.getParent();
                FileSystem fs = bundle.getFileSystem(job.getConfiguration());
                Path pending = generating(job);
                if (!fs.exists(pending)) {
                    return; // Already handed off. The loader may have consumed the entire directory.
                }
                Path mapFiles = new Path(bundle, "mapFiles");
                if (!fs.exists(mapFiles)) {
                    super.commitJobInternal(job);
                    Path staged = new Path(subtotals, "_bulk");
                    fs.delete(staged, true); // A previous commit attempt may have stopped mid-write.
                    writeBulkFiles(job, fs, subtotals, staged);
                    if (!fs.rename(staged, mapFiles)) {
                        throw new IOException("Could not publish bulk files to " + mapFiles);
                    }
                }
                if (fs.exists(subtotals) && !fs.delete(subtotals, true)) {
                    throw new IOException("Could not remove " + subtotals);
                }
                if (!fs.rename(pending, new Path(bundle, BulkIngestMapFileLoader.COMPLETE_FILE_MARKER))) {
                    throw new IOException("Could not mark bulk files ready at " + bundle);
                }
            }

            @Override
            public boolean isCommitJobRepeatable(JobContext job) {
                return true;
            }

            @Override
            public void abortJob(JobContext job, JobStatus.State state) throws IOException {
                discard(job);
            }
        };
    }

    static void discard(JobContext job) throws IOException {
        Path bundle = getOutputPath(job).getParent();
        FileSystem fs = bundle.getFileSystem(job.getConfiguration());
        if (fs.exists(generating(job)) && !fs.delete(bundle, true)) {
            throw new IOException("Could not remove incomplete output at " + bundle);
        }
    }

    private static void writeBulkFiles(JobContext job, FileSystem fs, Path subtotals, Path staged) throws IOException {
        Configuration conf = job.getConfiguration();
        String row = FieldIndexCountMapper.JSON.readValue(conf.getRaw(ROW), String.class);
        ColumnVisibility visibility = new ColumnVisibility(FieldIndexCountMapper.JSON.readValue(conf.getRaw(VISIBILITY), byte[].class));
        long timestamp = conf.getLong(TIMESTAMP, 0);
        Map<Key,Long> totals = new TreeMap<>();
        for (int partition = 0; partition < job.getNumReduceTasks(); partition++) {
            Path file = new Path(subtotals, String.format(Locale.ROOT, "part-r-%05d", partition));
            try (SequenceFile.Reader reader = new SequenceFile.Reader(conf, SequenceFile.Reader.file(file))) {
                Key metric = new Key();
                LongWritable count = new LongWritable();
                while (reader.next(metric, count)) {
                    Key cell = new Key(row, metric.getRow().toString(), metric.getColumnFamily().toString(), visibility, timestamp);
                    totals.merge(cell, count.get(), Math::addExact);
                }
            }
        }

        Map<Key,String> cells = new TreeMap<>();
        totals.forEach((cell, count) -> cells.put(cell, count.toString()));
        Map<String,String> policies = FieldIndexCountMapper.JSON.readValue(conf.getRaw(POLICIES), STRING_MAP);
        policies.forEach((name, value) -> cells.put(new Key(row, "policy", name, visibility, timestamp), value));
        cells.put(new Key(row, "status", "complete", visibility, timestamp), "1");

        Path table = new Path(staged, conf.get(COUNTS));
        fs.mkdirs(table);
        Map<String,String> properties = FieldIndexCountMapper.JSON.readValue(FieldIndexCountJob.jobSecret(job, FILE_PROPERTIES), STRING_MAP);
        try (RFileWriter writer = RFile.newWriter().to(new Path(table, RFILE).toString()).withFileSystem(fs).withTableProperties(properties).build()) {
            for (var cell : cells.entrySet()) {
                writer.append(cell.getKey(), new Value(cell.getValue()));
            }
        }
        LoadPlan plan = LoadPlan.builder().loadFileTo(RFILE, LoadPlan.RangeType.FILE, row, row).build();
        try (var out = fs.create(new Path(table, "accumulo-bulk-loadplan.json"))) {
            out.write(plan.toJson().getBytes(StandardCharsets.UTF_8));
        }
    }
}
