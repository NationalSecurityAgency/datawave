package datawave.ingest.mapreduce.job.writer;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.rfile.RFile;
import org.apache.accumulo.core.client.rfile.RFileWriter;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.collect.Multimap;
import com.google.common.collect.TreeMultimap;

import datawave.ingest.data.config.ingest.BaseIngestHelper;
import datawave.ingest.mapreduce.job.BulkIngestCounters;
import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.ConstraintChecker;
import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.mapreduce.job.statsd.StatsDHelper;
import datawave.util.accumulo.RFileUtil;

/**
 * Cross-event spilling sorted {@link ContextWriter} replacing {@link SpillingSortedContextWriter}.
 * <p>
 * Accumulates committed entries in a bounded sorted buffer ({@link #SPILLING_MAX_ENTRIES} / {@link #SPILLING_MAX_BYTES}), spilling sorted RFiles to
 * {@link #WORK_DIR} only when thresholds are reached, on explicit {@link #flush(TaskInputOutputContext)}, or during {@link #cleanup(TaskInputOutputContext)}.
 * During {@link #cleanup(TaskInputOutputContext)}, all spilled RFiles for this task attempt are merge-scanned in sorted order into the output context and
 * deleted.
 * <p>
 * Because this class implements {@link CrossEventContextWriter}, per-event {@code commit()} calls from {@link EventStagingContextWriter} do not force tiny
 * per-event or per-key RFile spills. Direct standalone calls to {@link #commit(TaskInputOutputContext)} delegate to {@link #flush(TaskInputOutputContext)}.
 */
public class TieredSpillingSortedContextWriter extends StatsDHelper implements CrossEventContextWriter<BulkIngestKey,Value> {

    private static final Logger log = LoggerFactory.getLogger(TieredSpillingSortedContextWriter.class);

    public static final String WORK_DIR = SpillingSortedContextWriter.WORK_DIR;
    public static final String SPILLING_MAX_ENTRIES = "spilling.context.writer.max.entries";
    public static final String SPILLING_MAX_BYTES = "spilling.context.writer.max.bytes";

    public static final int DEFAULT_MAX_ENTRIES = 100_000;
    public static final long DEFAULT_MAX_BYTES = 64L * 1024L * 1024L;

    private Path workDirPath;
    private FileSystem fs;
    private int flushCount = 0;

    private TreeMultimap<BulkIngestKey,Value> sortedBuffer = TreeMultimap.create();
    private long bufferedBytes = 0;
    private int maxEntries = DEFAULT_MAX_ENTRIES;
    private long maxBytes = DEFAULT_MAX_BYTES;

    private BulkIngestCounters counters = null;
    private String simpleClassName = null;
    private long count = 0;
    private ConstraintChecker constraintChecker = null;

    @Override
    public void setup(Configuration conf, boolean outputTableCounters) throws IOException, InterruptedException {
        setup(conf, outputTableCounters, true);
    }

    @Override
    public void setup(Configuration conf, boolean outputTableCounters, boolean checkConstraints) throws IOException, InterruptedException {
        this.counters = null;
        this.simpleClassName = null;
        this.count = 0;
        this.constraintChecker = null;
        this.flushCount = 0;
        this.sortedBuffer = TreeMultimap.create();
        this.bufferedBytes = 0;

        String workDir = conf.get(WORK_DIR);
        if (workDir == null) {
            throw new IllegalStateException(WORK_DIR + " must be specified");
        }

        workDirPath = new Path(workDir);
        fs = workDirPath.getFileSystem(conf);

        if (fs.exists(workDirPath) && !fs.isDirectory(workDirPath)) {
            throw new IllegalStateException(WORK_DIR + ": " + workDirPath + " is not a directory");
        }

        maxEntries = conf.getInt(SPILLING_MAX_ENTRIES, DEFAULT_MAX_ENTRIES);
        maxBytes = conf.getLong(SPILLING_MAX_BYTES, DEFAULT_MAX_BYTES);

        if (outputTableCounters) {
            counters = new BulkIngestCounters(conf);
            boolean deleteMode = conf.getBoolean(BaseIngestHelper.INGEST_MODE_DELETE, false);
            Set<String> tables = TableConfigurationUtil.getJobOutputTableNames(conf);
            for (String table : tables) {
                counters.createCounter(table, deleteMode);
            }
        }
        if (conf.getBoolean(AbstractContextWriter.CONTEXT_WRITER_COUNTERS, false)) {
            simpleClassName = getClass().getSimpleName();
        }
        if (outputTableCounters || simpleClassName != null) {
            super.setup(conf);
        }
        if (checkConstraints) {
            ConstraintChecker checker = ConstraintChecker.create(conf);
            if (checker.isConfigured()) {
                this.constraintChecker = checker;
            }
        }
    }

    @Override
    public void write(BulkIngestKey key, Value value, TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        if (constraintChecker != null) {
            constraintChecker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
        }
        if (sortedBuffer.put(key, value)) {
            bufferedBytes += AbstractStreamingContextWriter.estimateEntryBytes(key, value);
        }
        this.count++;
        if (counters != null) {
            counters.incrementCounter(key);
        }
        if (sortedBuffer.size() >= maxEntries || bufferedBytes >= maxBytes) {
            flush(context);
        }
    }

    @Override
    public void write(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        if (entries == null || entries.isEmpty()) {
            return;
        }
        if (constraintChecker != null) {
            for (BulkIngestKey key : entries.keySet()) {
                constraintChecker.check(key.getTableName(), AbstractStreamingContextWriter.getVisibilityBytes(key.getKey()));
            }
        }
        for (Map.Entry<BulkIngestKey,Collection<Value>> entry : entries.asMap().entrySet()) {
            BulkIngestKey key = entry.getKey();
            Collection<Value> values = entry.getValue();
            for (Value value : values) {
                if (sortedBuffer.put(key, value)) {
                    bufferedBytes += AbstractStreamingContextWriter.estimateEntryBytes(key, value);
                }
            }
            int size = values.size();
            this.count += size;
            if (counters != null) {
                counters.incrementCounter(key, size);
            }
        }
        if (sortedBuffer.size() >= maxEntries || bufferedBytes >= maxBytes) {
            flush(context);
        }
    }

    @Override
    public void commit(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        flush(context);
    }

    @Override
    public void flush(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        if (sortedBuffer.isEmpty()) {
            return;
        }
        TreeMultimap<BulkIngestKey,Value> toSpill = sortedBuffer;
        sortedBuffer = TreeMultimap.create();
        bufferedBytes = 0;

        Map<String,RFileWriter> writerMap = new HashMap<>();
        IOException firstCloseException = null;
        try {
            String attempt = context.getTaskAttemptID().toString();
            for (BulkIngestKey bik : toSpill.keySet()) {
                String tableName = bik.getTableName().toString();
                RFileWriter writer = writerMap.get(tableName);
                if (writer == null) {
                    writer = getSpillWriter(tableName, attempt, flushCount);
                    writerMap.put(tableName, writer);
                }

                for (Value v : toSpill.get(bik)) {
                    writer.append(bik.getKey(), v);
                }
                context.progress();
            }
        } finally {
            flushCount++;
            for (RFileWriter writer : writerMap.values()) {
                try {
                    writer.close();
                } catch (IOException e) {
                    if (firstCloseException == null) {
                        firstCloseException = e;
                    } else {
                        firstCloseException.addSuppressed(e);
                    }
                    log.error("Failed to close spill RFileWriter", e);
                }
            }
        }
        if (firstCloseException != null) {
            throw firstCloseException;
        }
    }

    private RFileWriter getSpillWriter(String table, String attempt, int currentFlushCount) throws IOException {
        Path tableAttemptPath = new Path(workDirPath, table + "/" + attempt);
        if (!fs.exists(tableAttemptPath)) {
            if (!fs.mkdirs(tableAttemptPath)) {
                throw new IOException("Could not create directory for spill " + tableAttemptPath);
            }
        }

        Path spillFile = new Path(tableAttemptPath, currentFlushCount + ".rf");
        if (fs.exists(spillFile)) {
            throw new IllegalStateException("spill file already exists " + spillFile);
        }

        return RFile.newWriter().to(spillFile.toString()).withFileSystem(fs).build();
    }

    @Override
    public void rollback() throws IOException, InterruptedException {
        if (!sortedBuffer.isEmpty()) {
            count -= sortedBuffer.size();
            if (counters != null) {
                for (Map.Entry<BulkIngestKey,Collection<Value>> entry : sortedBuffer.asMap().entrySet()) {
                    counters.incrementCounter(entry.getKey(), -entry.getValue().size());
                }
            }
            sortedBuffer = TreeMultimap.create();
            bufferedBytes = 0;
        }
    }

    @Override
    public void cleanup(TaskInputOutputContext<?,?,BulkIngestKey,Value> context) throws IOException, InterruptedException {
        flush(context);

        if (fs.exists(workDirPath)) {
            String attempt = context.getTaskAttemptID().toString();
            for (FileStatus file : fs.listStatus(workDirPath)) {
                if (file.isDirectory()) {
                    Text tableName = new Text(file.getPath().getName());
                    Path attemptDir = new Path(workDirPath, tableName + "/" + attempt);
                    if (fs.exists(attemptDir)) {
                        String globPattern = attemptDir + "/*.rf";
                        FileStatus[] rfiles = fs.globStatus(new Path(globPattern));
                        if (rfiles != null && rfiles.length > 0) {
                            try (Scanner scanner = RFileUtil.getRFileScanner(context.getConfiguration(),
                                            Arrays.stream(rfiles).map(rfile -> rfile.getPath().toString()).toArray(String[]::new))) {
                                scanner.setRange(new Range());
                                Iterator<Map.Entry<Key,Value>> itr = scanner.iterator();
                                while (itr.hasNext()) {
                                    Map.Entry<Key,Value> entry = itr.next();
                                    context.write(new BulkIngestKey(tableName, entry.getKey()), entry.getValue());
                                    context.progress();
                                }
                            }
                            for (FileStatus rfile : rfiles) {
                                fs.delete(rfile.getPath(), false);
                            }
                        }
                        fs.delete(attemptDir, false);
                    }
                }
            }
        }

        if (simpleClassName != null) {
            getCounter(context, "ContextWriter", simpleClassName).increment(this.count);
            this.count = 0;
        }
        if (counters != null) {
            counters.flush(getContext(context));
        }
        super.close();
    }
}
