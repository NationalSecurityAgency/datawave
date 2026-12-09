package datawave.ingest.mapreduce.job.count;

import java.io.IOException;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.ConditionalWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.data.Condition;
import org.apache.accumulo.core.data.ConditionalMutation;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.JobStatus;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.OutputCommitter;
import org.apache.hadoop.mapreduce.OutputFormat;
import org.apache.hadoop.mapreduce.RecordWriter;
import org.apache.hadoop.mapreduce.TaskAttemptContext;
import org.apache.hadoop.mapreduce.TaskType;

import com.fasterxml.jackson.core.type.TypeReference;

import datawave.scan.ScannerBuilder;

/** Each reducer commits its final daily values to Accumulo. Publish the complete observation in one mutation. */
public class FieldIndexCountOutputFormat extends OutputFormat<Key,LongWritable> {
    private static final String COUNTS = FieldIndexCountMapper.PREFIX + "countsTable";
    private static final String ROW = FieldIndexCountMapper.PREFIX + "resultRow";
    private static final String POLICIES = FieldIndexCountMapper.PREFIX + "policies";
    private static final String RUN = FieldIndexCountMapper.PREFIX + "run";
    private static final String PART = "partition";
    private static final String OPEN = "open";
    private static final String STATE = "state";
    private static final TypeReference<Map<String,Map<String,Long>>> DAYS = new TypeReference<>() {};

    // A task's RecordWriter and OutputCommitter share its OutputFormat instance. Only an authorized commitTask writes.
    private final Map<String,Map<String,Long>> days = new TreeMap<>();

    static void configure(Job job, String table, String row, Map<String,String> policies) throws IOException {
        Configuration conf = job.getConfiguration();
        conf.setBoolean(MRJobConfig.SETUP_CLEANUP_NEEDED, true);
        conf.set(COUNTS, table);
        conf.set(RUN, UUID.randomUUID().toString());
        // JSON escapes the NUL separators for the Hadoop configuration XML.
        conf.set(ROW, FieldIndexCountMapper.JSON.writeValueAsString(row));
        conf.set(POLICIES, FieldIndexCountMapper.JSON.writeValueAsString(policies));
    }

    private static String pendingRow(JobContext context) {
        return "\0field-count\0" + context.getConfiguration().get(RUN);
    }

    @Override
    public void checkOutputSpecs(JobContext context) {
        // The driver checks the Accumulo destination before submission.
    }

    @Override
    public RecordWriter<Key,LongWritable> getRecordWriter(TaskAttemptContext context) {
        return new RecordWriter<>() {
            @Override
            public void write(Key key, LongWritable count) {
                days.computeIfAbsent(key.getColumnFamily().toString(), ignored -> new TreeMap<>()).put(key.getRow().toString(), count.get());
            }

            @Override
            public void close(TaskAttemptContext task) {}
        };
    }

    @Override
    public OutputCommitter getOutputCommitter(TaskAttemptContext context) {
        return new OutputCommitter() {
            @Override
            public void setupJob(JobContext job) throws IOException {
                Mutation begin = new Mutation(pendingRow(job));
                begin.put(STATE, OPEN, "1");
                writeMutation(job, begin);
            }

            @Override
            public void setupTask(TaskAttemptContext task) {}

            @Override
            public boolean needsTaskCommit(TaskAttemptContext task) {
                return task.getTaskAttemptID().getTaskType() == TaskType.REDUCE;
            }

            @Override
            public void commitTask(TaskAttemptContext task) throws IOException {
                String table = task.getConfiguration().get(COUNTS);
                ConditionalMutation part = new ConditionalMutation(pendingRow(task), new Condition(STATE, OPEN).setValue("1"));
                part.put(new Text(PART), new Text(Integer.toString(task.getTaskAttemptID().getTaskID().getId())),
                                new Value(FieldIndexCountMapper.JSON.writeValueAsBytes(days)));
                try (AccumuloClient client = FieldIndexCountJob.newClient(task); ConditionalWriter writer = client.createConditionalWriter(table)) {
                    ConditionalWriter.Status status = writer.write(part).getStatus();
                    if (status != ConditionalWriter.Status.ACCEPTED) {
                        throw new IOException("Could not commit " + task.getTaskAttemptID() + " to " + table + ": " + status);
                    }
                } catch (Exception e) {
                    throw new IOException("Failed to write reducer counts to " + table, e);
                }
            }

            @Override
            public void abortTask(TaskAttemptContext task) {
                // Attempts that fail before commit have only in-memory results. A replacement overwrites its partition cell.
            }

            @Override
            public void commitJob(JobContext job) throws IOException {
                Configuration conf = job.getConfiguration();
                String table = conf.get(COUNTS);
                String row = FieldIndexCountMapper.JSON.readValue(conf.getRaw(ROW), String.class);
                try (AccumuloClient client = FieldIndexCountJob.newClient(job)) {
                    if (!FieldIndexCountJob.published(client, table, row)) {
                        Map<Key,Long> totals = readPartitions(job, client, table);
                        Map<String,String> policies = FieldIndexCountMapper.JSON.readValue(conf.getRaw(POLICIES), new TypeReference<Map<String,String>>() {});
                        FieldIndexCountJob.publish(client, table, row, totals, policies);
                    }
                } catch (Exception e) {
                    throw new IOException("Could not publish field index counts to " + table, e);
                }
                clearPending(job);
            }

            @Override
            public boolean isCommitJobRepeatable(JobContext job) {
                return true;
            }

            @Override
            public void abortJob(JobContext job, JobStatus.State state) throws IOException {
                clearPending(job);
            }
        };
    }

    private static Map<Key,Long> readPartitions(JobContext job, AccumuloClient client, String table) throws IOException {
        Map<Key,Long> totals = new TreeMap<>();
        int partitions = 0;
        int lastPartition = -1;
        try (Scanner scanner = ScannerBuilder.create(client).setTableName(table).setAuthorizations(Authorizations.EMPTY).build()) {
            scanner.setRange(new Range(pendingRow(job)));
            scanner.fetchColumnFamily(new Text(PART));
            for (Map.Entry<Key,Value> part : scanner) {
                int partition = Integer.parseInt(part.getKey().getColumnQualifier().toString());
                if (partition < 0 || partition >= job.getNumReduceTasks()) {
                    throw new IOException("Unexpected reducer partition " + partition);
                }
                // A table may expose several versions of the same partition cell. Accumulo returns the newest first.
                if (partition == lastPartition) {
                    continue;
                }
                lastPartition = partition;
                for (var day : FieldIndexCountMapper.JSON.readValue(part.getValue().get(), DAYS).entrySet()) {
                    for (var metric : day.getValue().entrySet()) {
                        if (totals.put(new Key(metric.getKey(), day.getKey()), metric.getValue()) != null) {
                            throw new IOException("Duplicate reducer output for " + day.getKey() + " " + metric.getKey());
                        }
                    }
                }
                partitions++;
            }
        }
        if (partitions != job.getNumReduceTasks()) {
            throw new IOException("Expected " + job.getNumReduceTasks() + " committed partitions, found " + partitions);
        }
        return totals;
    }

    private static void clearPending(JobContext job) throws IOException {
        Mutation cleanup = new Mutation(pendingRow(job));
        cleanup.putDelete(STATE, OPEN);
        for (int i = 0; i < job.getNumReduceTasks(); i++) {
            cleanup.putDelete(PART, Integer.toString(i));
        }
        writeMutation(job, cleanup);
    }

    private static void writeMutation(JobContext job, Mutation mutation) throws IOException {
        String table = job.getConfiguration().get(COUNTS);
        try (AccumuloClient client = FieldIndexCountJob.newClient(job); BatchWriter writer = client.createBatchWriter(table)) {
            writer.addMutation(mutation);
        } catch (Exception e) {
            throw new IOException("Could not update pending field index counts in " + table, e);
        }
    }
}
