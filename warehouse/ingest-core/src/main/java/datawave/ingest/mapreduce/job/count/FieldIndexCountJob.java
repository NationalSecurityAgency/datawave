package datawave.ingest.mapreduce.job.count;

import static datawave.ingest.mapreduce.job.count.FieldIndexCountMapper.PREFIX;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.UUID;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.ConditionalWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.conf.Property;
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
import org.apache.hadoop.io.SequenceFile;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.lib.input.LineRecordReader;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;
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

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new FieldIndexCountJob(), args));
    }

    @Override
    public int run(String[] args) throws Exception {
        // The original standalone invocation supplied a client properties file followed by five job arguments.
        boolean fileInvocation = args.length == 6 || (args.length == 10 && "--compare-age-off".equals(args[6]));
        AccumuloCliOptions connection = new AccumuloCliOptions();
        Options options = fileInvocation ? new Options() : connection.getOptions();
        options.addOption(Option.builder().longOpt("compare-age-off").numberOfArgs(3).build());
        CommandLine cli;
        try {
            cli = new DefaultParser().parse(options, args);
        } catch (ParseException e) {
            System.err.println(e.getMessage());
            return 2;
        }
        List<String> positional = cli.getArgList();
        // Also accept the original file argument when the ingest launcher supplies its warehouse options.
        String clientProperties = positional.size() == 6 ? positional.remove(0) : null;
        if (positional.size() != 5 || (clientProperties == null && !connection.hasRequiredOptions(cli))) {
            System.err.println("Usage: FieldIndexCountJob [Hadoop options] -i <instance> -zk <zookeepers> -u <user> -p <password|env:VAR> "
                            + "<source table> <field> <counts table> <HDFS work dir> <reducers> [--compare-age-off <old.properties|off> <new.properties|off> <ISO instant>]");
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
        String day = LocalDate.now(ZoneOffset.UTC).format(DateTimeFormatter.BASIC_ISO_DATE);
        String row = source + "\0" + field + "\0" + day;
        Job job = Job.getInstance(getConf(), "Field index count " + source + " " + field + " " + day);
        Set<Path> policyPaths = new HashSet<>();
        Map<String,String> policies = Map.of();
        if (comparison != null) {
            policies = AgeOffComparison.configure(job.getConfiguration(), comparison[0], comparison[1], comparison[2], policyPaths);
            String comparisonId = DigestUtils.sha256Hex(FieldIndexCountMapper.JSON.writeValueAsBytes(policies));
            row += "\0ageoff\0" + comparisonId;
            job.setJobName(job.getJobName() + " ageoff " + comparisonId);
            log.info("Age-off comparison " + comparisonId + " for " + source + " " + field + " " + day);
        }
        try (AccumuloClient client = openClient(clientProperties, connection, cli)) {
            if (published(client, counts, row)) {
                log.info("Already published " + source + " " + field + " for " + day);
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
            job.getConfiguration().setInt(LineRecordReader.MAX_LINE_LENGTH, Integer.MAX_VALUE);
            for (String dependency : job.getConfiguration().getTrimmedStrings("tmpjars")) {
                job.addFileToClassPath(new Path(dependency));
            }
            job.setJarByClass(getClass());
            job.setMapperClass(FieldIndexCountMapper.class);
            job.setCombinerClass(FieldIndexCountReducer.DistinctCombiner.class);
            job.setReducerClass(FieldIndexCountReducer.class);
            job.setNumReduceTasks(reducers);
            job.setInputFormatClass(NLineInputFormat.class);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(ByteWritable.class);
            job.setOutputKeyClass(Key.class);
            job.setOutputValueClass(LongWritable.class);
            job.setOutputFormatClass(SequenceFileOutputFormat.class);
            job.getConfiguration().set(PREFIX + "field", field);
            job.getConfiguration().set(PREFIX + "auths", client.securityOperations().getUserAuthorizations(client.whoami()).serialize());
            Map<String,String> cryptoProperties = new HashMap<>();
            client.tableOperations().getConfiguration(source).forEach((key, value) -> {
                if (comparison != null && (key.startsWith("table.custom.timestamp.current.") || key.equals("table.custom.isindextable"))) {
                    job.getConfiguration().set(PREFIX + "ruleTable." + key, value);
                }
                if (key.startsWith(Property.TABLE_CRYPTO_PREFIX.getKey())) {
                    cryptoProperties.put(key, value);
                }
                if (key.equals(Property.TABLE_DEFAULT_SCANTIME_VISIBILITY.getKey())) {
                    job.getConfiguration().set(PREFIX + "defaultVisibility", value);
                }
            });
            job.getCredentials().addSecretKey(FieldIndexCountMapper.CRYPTO_PROPERTIES, FieldIndexCountMapper.JSON.writeValueAsBytes(cryptoProperties));

            Path work = new Path(positional.get(3), "field-count-" + UUID.randomUUID());
            FileSystem fs = work.getFileSystem(getConf());
            fs.mkdirs(work, new FsPermission((short) 0700));
            try {
                Path manifest = new Path(work, "tablets");
                Set<Path> volumes = writeManifest(client, source, fs, manifest);
                volumes.addAll(policyPaths);
                TokenCache.obtainTokensForNamenodes(job.getCredentials(), volumes.toArray(new Path[0]), job.getConfiguration());
                NLineInputFormat.addInputPath(job, manifest);
                Path output = new Path(work, "counts");
                SequenceFileOutputFormat.setOutputPath(job, output);
                if (!job.waitForCompletion(true)) {
                    return 1;
                }
                publish(client, counts, row, totals(fs, output), policies);
                return 0;
            } finally {
                fs.delete(work, true);
            }
        }
    }

    private static AccumuloClient openClient(String properties, AccumuloCliOptions connection, CommandLine cli) {
        if (properties != null) {
            return Accumulo.newClient().from(properties).build();
        }
        Configuration driverConf = new Configuration(false);
        connection.setCommandLine(cli);
        connection.setAccumuloConfiguration(driverConf);
        AccumuloHelper helper = new AccumuloHelper();
        helper.setup(driverConf);
        return helper.newClient();
    }

    private static Set<Path> writeManifest(AccumuloClient client, String source, FileSystem fs, Path manifest) throws IOException {
        String id = client.tableOperations().tableIdMap().get(source);
        if (id == null) {
            throw new IllegalArgumentException("Unknown table " + source);
        }
        Set<Path> volumes = new HashSet<>();
        boolean sawLastTablet = false;
        try (BufferedWriter writer = new BufferedWriter(new OutputStreamWriter(fs.create(manifest, false), StandardCharsets.UTF_8));
                        TabletsMetadata tablets = TabletsMetadata.builder(client).forTable(TableId.of(id))
                                        .fetch(TabletMetadata.ColumnType.FILES, TabletMetadata.ColumnType.PREV_ROW).checkConsistency().build()) {
            for (TabletMetadata metadata : tablets) {
                sawLastTablet = metadata.getEndRow() == null;
                FieldIndexCountMapper.Tablet tablet = new FieldIndexCountMapper.Tablet();
                tablet.previous = metadata.getPrevEndRow() == null ? null : metadata.getPrevEndRow().copyBytes();
                tablet.end = sawLastTablet ? null : metadata.getEndRow().copyBytes();
                for (Map.Entry<StoredTabletFile,DataFileValue> entry : metadata.getFilesMap().entrySet()) {
                    Path file = entry.getKey().getPath();
                    volumes.add(new Path(file.toUri().getScheme(), file.toUri().getAuthority(), "/"));
                    tablet.files.put(file.toString(), entry.getValue().isTimeSet() ? entry.getValue().getTime() : null);
                }
                if (!tablet.files.isEmpty()) {
                    writer.write(FieldIndexCountMapper.JSON.writeValueAsString(tablet));
                    writer.newLine();
                }
            }
        }
        if (!sawLastTablet) {
            throw new IOException("Incomplete tablet metadata for " + source);
        }
        return volumes;
    }

    private Map<Key,Long> totals(FileSystem fs, Path output) throws IOException {
        Map<Key,Long> totals = new TreeMap<>();
        for (FileStatus part : fs.globStatus(new Path(output, "part-r-*"))) {
            try (SequenceFile.Reader reader = new SequenceFile.Reader(getConf(), SequenceFile.Reader.file(part.getPath()))) {
                Key metric = new Key();
                LongWritable count = new LongWritable();
                while (reader.next(metric, count)) {
                    totals.merge(new Key(metric), count.get(), Math::addExact);
                }
            }
        }
        return totals;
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
