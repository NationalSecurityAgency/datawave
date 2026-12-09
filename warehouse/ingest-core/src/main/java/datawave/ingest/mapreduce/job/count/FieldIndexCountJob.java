package datawave.ingest.mapreduce.job.count;

import static datawave.ingest.mapreduce.job.count.FieldIndexCountMapper.PREFIX;

import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.ConditionalWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.data.Condition;
import org.apache.accumulo.core.data.ConditionalMutation;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.metadata.StoredTabletFile;
import org.apache.accumulo.core.metadata.schema.DataFileValue;
import org.apache.accumulo.core.metadata.schema.TabletMetadata;
import org.apache.accumulo.core.metadata.schema.TabletsMetadata;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.security.TablePermission;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Option;
import org.apache.commons.cli.Options;
import org.apache.commons.cli.ParseException;
import org.apache.commons.codec.digest.DigestUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.io.ByteWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.mapreduce.security.TokenCache;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;
import org.apache.log4j.Logger;

import datawave.ingest.data.config.ingest.AccumuloHelper;
import datawave.ingest.util.AccumuloCliOptions;
import datawave.scan.ScannerBuilder;

public class FieldIndexCountJob extends Configured implements Tool {
    private static final Logger log = Logger.getLogger(FieldIndexCountJob.class);
    private static final String STATUS = "status";
    private static final String COMPLETE = "complete";

    static final String MISSING_FILE_RETRIES = PREFIX + "missingFileRetries";

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new FieldIndexCountJob(), args));
    }

    @Override
    public int run(String[] args) throws Exception {
        AccumuloCliOptions connection = new AccumuloCliOptions();
        Options options = new Options();
        // Validate credentials after parsing since standalone invocations can supply a client properties file instead.
        for (Option option : connection.getOptions().getOptions()) {
            option.setRequired(false);
            options.addOption(option);
        }
        options.addOption(Option.builder().longOpt("compare-age-off").numberOfArgs(3).build());
        options.addOption(Option.builder().longOpt("shard-date-range").numberOfArgs(2).build());
        options.addOption(Option.builder().longOpt("accumulo-fallback").build());
        CommandLine cli;
        String[] shardDates;
        try {
            cli = new DefaultParser().parse(options, args);
            shardDates = cli.getOptionValues("shard-date-range");
            if (shardDates != null) {
                validateShardDates(shardDates);
            }
        } catch (ParseException e) {
            System.err.println(e.getMessage());
            return 2;
        }
        List<String> positional = cli.getArgList();
        // Also accept the original file argument when the ingest launcher supplies its warehouse options.
        String clientProperties = positional.size() == 6 ? positional.remove(0) : null;
        boolean hasConnectionOptions = connection.getOptions().getOptions().stream().anyMatch(option -> cli.hasOption(option.getOpt()));
        if (positional.size() != 5 || ((clientProperties == null || hasConnectionOptions) && !connection.hasRequiredOptions(cli))) {
            System.err.println("Usage: FieldIndexCountJob [Hadoop options] -i <instance> -zk <zookeepers> -u <user> -p <password|env:VAR> "
                            + "<source table> <field> <counts table> <HDFS work dir> <reducers> [--shard-date-range <yyyyMMdd> <yyyyMMdd>] "
                            + "[--accumulo-fallback] [--compare-age-off <old.properties|off> <new.properties|off> <ISO instant>]");
            return 2;
        }
        String source = positional.get(0);
        String field = positional.get(1);
        String counts = positional.get(2);
        int reducers = Integer.parseInt(positional.get(4));
        String[] comparison = cli.getOptionValues("compare-age-off");
        if (comparison != null && comparison.length != 3) {
            throw new IllegalArgumentException("--compare-age-off requires two policies and an evaluation instant");
        }
        if (field.isBlank() || field.indexOf('\0') >= 0 || reducers < 1 || source.equals(counts)) {
            throw new IllegalArgumentException("Specify an indexed field, a separate counts table, and at least one reducer");
        }
        Instant started = Instant.now();
        String day = LocalDate.ofInstant(started, ZoneOffset.UTC).format(DateTimeFormatter.BASIC_ISO_DATE);
        String row = source + "\0" + field + "\0" + day;
        Job job = Job.getInstance(getConf(), "Field index count " + source + " " + field + " " + day);
        if (shardDates != null) {
            row += "\0range\0" + shardDates[0] + "\0" + shardDates[1];
            job.setJobName(job.getJobName() + " shards " + shardDates[0] + "-" + shardDates[1]);
        }
        Set<Path> policyPaths = new HashSet<>();
        Map<String,String> policies = Map.of();
        if (comparison != null) {
            policies = AgeOffComparison.configure(job.getConfiguration(), comparison[0], comparison[1], comparison[2], policyPaths);
            String comparisonId = DigestUtils.sha256Hex(FieldIndexCountMapper.JSON.writeValueAsBytes(policies));
            row += "\0ageoff\0" + comparisonId;
            job.setJobName(job.getJobName() + " ageoff " + comparisonId);
            log.info("Age-off comparison " + comparisonId + " for " + source + " " + field + " " + day);
        }
        Properties properties = clientProperties(clientProperties, connection, cli);
        try (AccumuloClient client = Accumulo.newClient().from(properties).build()) {
            if (published(client, counts, row)) {
                log.info("Already published " + job.getJobName());
                return 0;
            }
            if (!client.securityOperations().hasTablePermission(client.whoami(), source, TablePermission.READ)) {
                throw new IllegalStateException("Read permission required on " + source);
            }
            // A daily inventory must include every input record and every reducer.
            job.getConfiguration().setInt(MRJobConfig.MAP_FAILURES_MAX_PERCENT, 0);
            job.getConfiguration().setInt(MRJobConfig.REDUCE_FAILURES_MAXPERCENT, 0);
            job.getConfiguration().setLong(MRJobConfig.MAP_SKIP_MAX_RECORDS, 0);
            job.getConfiguration().setLong(MRJobConfig.REDUCE_SKIP_MAXGROUPS, 0);
            for (String dependency : job.getConfiguration().getTrimmedStrings("tmpjars")) {
                job.addFileToClassPath(new Path(dependency));
            }
            job.setJarByClass(getClass());
            job.setMapperClass(FieldIndexCountMapper.class);
            job.setCombinerClass(FieldIndexCountReducer.DistinctCombiner.class);
            job.setReducerClass(FieldIndexCountReducer.class);
            job.setNumReduceTasks(reducers);
            job.setInputFormatClass(TabletManifestInputFormat.class);
            configureTabletBatchSize(job);
            MultipleOutputs.addNamedOutput(job, FieldIndexCountMapper.RETRY_OUTPUT, SequenceFileOutputFormat.class, NullWritable.class, Text.class);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(ByteWritable.class);
            job.setOutputKeyClass(Key.class);
            job.setOutputValueClass(LongWritable.class);
            job.setOutputFormatClass(SequenceFileOutputFormat.class);
            job.getConfiguration().set(PREFIX + "field", field);
            job.getConfiguration().set(PREFIX + "auths", client.securityOperations().getUserAuthorizations(client.whoami()).serialize());
            TableScanIterators.configure(job, client.tableOperations().getConfiguration(source), policyPaths,
                            job.getConfiguration().getLong(AgeOffComparison.AS_OF, started.toEpochMilli()));

            Path work = new Path(positional.get(3), "field-count-" + UUID.randomUUID());
            FileSystem fs = work.getFileSystem(getConf());
            fs.mkdirs(work, new FsPermission((short) 0700));
            try {
                Map<Key,Long> totals = new TreeMap<>();
                if (!countTablets(client, source, job, fs, work, policyPaths, totals, shardDates, cli.hasOption("accumulo-fallback") ? properties : null)) {
                    return 1;
                }
                publish(client, counts, row, totals, policies);
                return 0;
            } finally {
                fs.delete(work, true);
            }
        }
    }

    private static void validateShardDates(String[] dates) throws ParseException {
        if (dates.length != 2 || dates[0].length() != 8 || dates[1].length() != 8) {
            throw new ParseException("--shard-date-range requires two dates in yyyyMMdd format");
        }
        try {
            LocalDate.parse(dates[0], DateTimeFormatter.BASIC_ISO_DATE);
            LocalDate.parse(dates[1], DateTimeFormatter.BASIC_ISO_DATE);
        } catch (DateTimeParseException e) {
            throw new ParseException("Invalid shard date '" + e.getParsedString() + "'. Expected yyyyMMdd.");
        }
        if (dates[0].compareTo(dates[1]) > 0) {
            throw new ParseException("--shard-date-range start day must be on or before the end day");
        }
    }

    private static Properties clientProperties(String properties, AccumuloCliOptions connection, CommandLine cli) {
        if (properties != null) {
            return Accumulo.newClientProperties().from(properties).build();
        }
        Configuration driverConf = new Configuration(false);
        connection.setCommandLine(cli);
        connection.setAccumuloConfiguration(driverConf);
        AccumuloHelper helper = new AccumuloHelper();
        helper.setup(driverConf);
        return helper.newClientProperties();
    }

    static void configureTabletBatchSize(Job job) {
        // Hadoop ships linespermap=1 in mapred-default.xml. Respect explicit site and command-line settings, including 1.
        String[] sources = job.getConfiguration().getPropertySources(NLineInputFormat.LINES_PER_MAP);
        int tablets = sources == null || Arrays.equals(sources, new String[] {"mapred-default.xml"}) ? 32 : NLineInputFormat.getNumLinesPerSplit(job);
        if (tablets < 1) {
            throw new IllegalArgumentException(NLineInputFormat.LINES_PER_MAP + " must be positive");
        }
        NLineInputFormat.setNumLinesPerSplit(job, tablets);
    }

    private boolean countTablets(AccumuloClient client, String source, Job template, FileSystem fs, Path work, Set<Path> policyPaths, Map<Key,Long> totals,
                    String[] shardDates, Properties fallbackProperties) throws Exception {
        String id = client.tableOperations().tableIdMap().get(source);
        if (id == null) {
            throw new IllegalArgumentException("Unknown table " + source);
        }
        int retries = template.getConfiguration().getInt(MISSING_FILE_RETRIES, 2);
        if (retries < 0) {
            throw new IllegalArgumentException(MISSING_FILE_RETRIES + " must be nonnegative");
        }
        TableId tableId = TableId.of(id);
        template.getConfiguration().set(TableScanIterators.TABLE_ID, id);
        template.getConfiguration().set(TableScanIterators.TABLE_NAME, source);
        FileStatus[] retryFiles = null;
        long pending = 0;
        for (int attempt = 0;; attempt++) {
            Path manifest = new Path(work, "tablets-" + attempt);
            Set<Path> volumes = new HashSet<>(policyPaths);
            try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(fs.create(manifest, false), StandardCharsets.UTF_8))) {
                if (retryFiles == null) {
                    // Tablet ranges are (previous, end]. Decimal shard numbers sort after the bare prefix and before ':'.
                    Text previous = shardDates == null ? null : new Text(shardDates[0] + "_");
                    Text end = shardDates == null ? null : new Text(shardDates[1] + "_:");
                    writeTablets(client, tableId, writer, volumes, previous, end);
                } else {
                    long refreshed = writeRefreshedTablets(client, tableId, writer, volumes, retryFiles);
                    if (refreshed != pending) {
                        throw new IOException("Expected " + pending + " tablet ranges to refresh, found " + refreshed);
                    }
                }
            }
            Job job = Job.getInstance(template.getConfiguration());
            job.getCredentials().addAll(template.getCredentials());
            if (attempt == retries && fallbackProperties != null) {
                ByteArrayOutputStream serialized = new ByteArrayOutputStream();
                fallbackProperties.store(serialized, null);
                job.getCredentials().addSecretKey(FieldIndexCountMapper.FALLBACK_CLIENT, serialized.toByteArray());
            }
            TokenCache.obtainTokensForNamenodes(job.getCredentials(), volumes.toArray(new Path[0]), job.getConfiguration());
            FileInputFormat.addInputPath(job, manifest);
            Path output = new Path(work, "counts-" + attempt);
            SequenceFileOutputFormat.setOutputPath(job, output);
            if (!job.waitForCompletion(true)) {
                return false;
            }
            retryFiles = fs.globStatus(new Path(output, FieldIndexCountMapper.RETRY_OUTPUT + "-m-*"));
            pending = job.getCounters().findCounter(FieldIndexCountMapper.Counters.TABLETS_WITH_MISSING_RFILES).getValue();
            long recovered = job.getCounters().findCounter(FieldIndexCountMapper.Counters.TABLETS_SCANNED_IN_ACCUMULO).getValue();
            if (recovered > 0) {
                log.info("Completed " + recovered + " tablet ranges using Accumulo fallback");
                pending -= recovered;
            }
            if ((pending == 0) != (retryFiles.length == 0)) {
                throw new IOException("Missing RFile counter disagrees with committed retry outputs");
            }
            if (pending > 0 && attempt == retries) {
                log.error(pending + " tablet ranges still have missing RFiles after " + retries + " retries");
                return false;
            }
            addTotals(fs, output, totals);
            if (pending == 0) {
                return true;
            }
            log.warn("Refreshing metadata for " + pending + " tablet ranges for retry " + (attempt + 1));
        }
    }

    private long writeRefreshedTablets(AccumuloClient client, TableId id, BufferedWriter writer, Set<Path> volumes, FileStatus[] retryFiles)
                    throws IOException {
        long refreshed = 0;
        for (FileStatus part : retryFiles) {
            try (SequenceFile.Reader reader = new SequenceFile.Reader(getConf(), SequenceFile.Reader.file(part.getPath()))) {
                Text line = new Text();
                while (reader.next(NullWritable.get(), line)) {
                    FieldIndexCountMapper.Tablet tablet = FieldIndexCountMapper.JSON.readValue(line.getBytes(), 0, line.getLength(),
                                    FieldIndexCountMapper.Tablet.class);
                    writeTablets(client, id, writer, volumes, tablet.previous == null ? null : new Text(tablet.previous),
                                    tablet.end == null ? null : new Text(tablet.end));
                    refreshed++;
                }
            }
        }
        return refreshed;
    }

    private static void writeTablets(AccumuloClient client, TableId id, BufferedWriter writer, Set<Path> volumes, Text previous, Text end) throws IOException {
        boolean covered = false;
        try (TabletsMetadata tablets = TabletsMetadata.builder(client).forTable(id).overlapping(previous, end)
                        .fetch(TabletMetadata.ColumnType.FILES, TabletMetadata.ColumnType.PREV_ROW).checkConsistency().build()) {
            for (TabletMetadata metadata : tablets) {
                Text lower = metadata.getPrevEndRow();
                Text upper = metadata.getEndRow();
                if (lower != null && (previous == null || lower.compareTo(previous) > 0)) {
                    throw new IOException("Gap in tablet metadata for " + id);
                }
                // Splits and merges can change the tablet boundaries between passes. Only count the requested rows.
                covered = upper == null || (end != null && upper.compareTo(end) >= 0);
                FieldIndexCountMapper.Tablet tablet = new FieldIndexCountMapper.Tablet();
                tablet.previous = previous == null ? null : previous.copyBytes();
                Text last = covered ? end : upper;
                tablet.end = last == null ? null : last.copyBytes();
                for (Map.Entry<StoredTabletFile,DataFileValue> entry : metadata.getFilesMap().entrySet()) {
                    Path file = entry.getKey().getPath();
                    volumes.add(new Path(file.toUri().getScheme(), file.toUri().getAuthority(), "/"));
                    tablet.files.put(file.toString(), entry.getValue().isTimeSet() ? entry.getValue().getTime() : null);
                }
                if (!tablet.files.isEmpty()) {
                    writer.write(FieldIndexCountMapper.JSON.writeValueAsString(tablet));
                    writer.newLine();
                }
                if (covered) {
                    break;
                }
                previous = upper;
            }
        }
        if (!covered) {
            throw new IOException("Incomplete tablet metadata for " + id);
        }
    }

    private void addTotals(FileSystem fs, Path output, Map<Key,Long> totals) throws IOException {
        for (FileStatus part : fs.globStatus(new Path(output, "part-r-*"))) {
            try (SequenceFile.Reader reader = new SequenceFile.Reader(getConf(), SequenceFile.Reader.file(part.getPath()))) {
                Key metric = new Key();
                LongWritable count = new LongWritable();
                while (reader.next(metric, count)) {
                    totals.merge(new Key(metric), count.get(), Math::addExact);
                }
            }
        }
    }

    private static boolean published(AccumuloClient client, String table, String row) {
        try (Scanner scanner = ScannerBuilder.create(client).setTableName(table).setAuthorizations(Authorizations.EMPTY).build()) {
            scanner.setRange(new Range(row));
            scanner.fetchColumn(new Text(STATUS), new Text(COMPLETE));
            return scanner.iterator().hasNext();
        }
    }

    private static void publish(AccumuloClient client, String table, String row, Map<Key,Long> totals, Map<String,String> policies) throws Exception {
        ConditionalMutation mutation = new ConditionalMutation(row, new Condition(STATUS, COMPLETE));
        totals.forEach((metric, count) -> mutation.put(metric.getRow().toString(), metric.getColumnFamily().toString(), Long.toString(count)));
        policies.forEach((name, value) -> mutation.put("policy", name, value));
        mutation.put(STATUS, COMPLETE, "1");
        try (ConditionalWriter writer = client.createConditionalWriter(table)) {
            ConditionalWriter.Status status = writer.write(mutation).getStatus();
            if (status != ConditionalWriter.Status.ACCEPTED && !published(client, table, row)) {
                throw new IOException("Could not publish daily counts: " + status);
            }
        }
    }
}
