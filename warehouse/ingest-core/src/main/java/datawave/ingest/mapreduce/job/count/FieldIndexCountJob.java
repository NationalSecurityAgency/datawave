package datawave.ingest.mapreduce.job.count;

import static datawave.ingest.mapreduce.job.count.FieldIndexCountMapper.PREFIX;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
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

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.ConditionalWriter;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.Condition;
import org.apache.accumulo.core.data.ConditionalMutation;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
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
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.ByteWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.JobContext;
import org.apache.hadoop.mapreduce.MRJobConfig;
import org.apache.hadoop.mapreduce.lib.input.NLineInputFormat;
import org.apache.hadoop.mapreduce.security.TokenCache;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.hadoop.util.StringUtils;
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

    private static final Text CLIENT_PROPERTIES = new Text(PREFIX + "clientProperties");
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
        boolean hasConnectionOptions = connection.getOptions().getOptions().stream().anyMatch(option -> cli.hasOption(option.getOpt()));
        // Older launchers supplied a work path before the reducer count, optionally preceded by a client properties file.
        String clientProperties = positional.size() == 6 || (positional.size() == 5 && !hasConnectionOptions) ? positional.remove(0) : null;
        if (positional.size() == 5) {
            positional.remove(3);
        }
        if (positional.size() != 4 || ((clientProperties == null || hasConnectionOptions) && !connection.hasRequiredOptions(cli))) {
            System.err.println("Usage: FieldIndexCountJob [Hadoop options] -i <instance> -zk <zookeepers> -u <user> -p <password|env:VAR> "
                            + "<source table> <field> <counts table> <reducers> [--shard-date-range <yyyyMMdd> <yyyyMMdd>] "
                            + "[--accumulo-fallback] [--compare-age-off <old.properties|off> <new.properties|off> <ISO instant>]");
            return 2;
        }
        String source = positional.get(0);
        String field = positional.get(1);
        String counts = positional.get(2);
        int reducers = Integer.parseInt(positional.get(3));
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
            job.getConfiguration().set(TabletInputFormat.START_DAY, shardDates[0]);
            job.getConfiguration().set(TabletInputFormat.END_DAY, shardDates[1]);
            row += "\0range\0" + shardDates[0] + "\0" + shardDates[1];
            job.setJobName(job.getJobName() + " shards " + shardDates[0] + "-" + shardDates[1]);
        }
        Set<Path> inputPaths = new HashSet<>();
        Map<String,String> policies = Map.of();
        if (comparison != null) {
            policies = AgeOffComparison.configure(job.getConfiguration(), comparison[0], comparison[1], comparison[2], inputPaths);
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
            job.setPartitionerClass(FieldIndexCountReducer.ShardPartitioner.class);
            job.setNumReduceTasks(reducers);
            job.setInputFormatClass(TabletInputFormat.class);
            configureTabletBatchSize(job);
            job.setMapOutputKeyClass(Text.class);
            job.setMapOutputValueClass(ByteWritable.class);
            job.setOutputKeyClass(Key.class);
            job.setOutputValueClass(LongWritable.class);
            job.setOutputFormatClass(FieldIndexCountOutputFormat.class);
            job.getConfiguration().set(PREFIX + "field", field);
            job.getConfiguration().set(PREFIX + "auths", client.securityOperations().getUserAuthorizations(client.whoami()).serialize());
            Configuration conf = job.getConfiguration();
            String id = client.tableOperations().tableIdMap().get(source);
            if (id == null) {
                throw new IllegalArgumentException("Unknown table " + source);
            }
            if (conf.getInt(MISSING_FILE_RETRIES, 2) < 0) {
                throw new IllegalArgumentException(MISSING_FILE_RETRIES + " must be nonnegative");
            }
            conf.set(TableScanIterators.TABLE_ID, id);
            conf.set(TableScanIterators.TABLE_NAME, source);
            conf.setBoolean(FieldIndexCountMapper.FALLBACK, cli.hasOption("accumulo-fallback"));
            Map<String,String> effective = client.tableOperations().getConfiguration(source);
            TableScanIterators.configure(job, effective, inputPaths, conf.getLong(AgeOffComparison.AS_OF, started.toEpochMilli()));
            // Workers discover RFiles after submission. Acquire delegation tokens for the configured Accumulo volumes up front.
            for (String volume : StringUtils.getTrimmedStrings(effective.get(Property.INSTANCE_VOLUMES.getKey()))) {
                inputPaths.add(new Path(volume));
            }
            TokenCache.obtainTokensForNamenodes(job.getCredentials(), inputPaths.toArray(new Path[0]), conf);
            configureClient(job, properties);
            FieldIndexCountOutputFormat.configure(job, counts, row, policies);
            return job.waitForCompletion(true) ? 0 : 1;
        }
    }

    static void configureClient(Job job, Properties properties) throws IOException {
        ByteArrayOutputStream serialized = new ByteArrayOutputStream();
        properties.store(serialized, null);
        job.getCredentials().addSecretKey(CLIENT_PROPERTIES, serialized.toByteArray());
    }

    static AccumuloClient newClient(JobContext context) throws IOException {
        Properties properties = new Properties();
        byte[] serialized = context.getCredentials().getSecretKey(CLIENT_PROPERTIES);
        if (serialized == null) {
            serialized = UserGroupInformation.getCurrentUser().getCredentials().getSecretKey(CLIENT_PROPERTIES);
        }
        if (serialized == null) {
            throw new IOException("Missing Accumulo job credentials");
        }
        properties.load(new ByteArrayInputStream(serialized));
        return Accumulo.newClient().from(properties).build();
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

    static boolean published(AccumuloClient client, String table, String row) {
        try (Scanner scanner = ScannerBuilder.create(client).setTableName(table).setAuthorizations(Authorizations.EMPTY).build()) {
            scanner.setRange(new Range(row));
            scanner.fetchColumn(new Text(STATUS), new Text(COMPLETE));
            return scanner.iterator().hasNext();
        }
    }

    static void publish(AccumuloClient client, String table, String row, Map<Key,Long> totals, Map<String,String> policies) throws Exception {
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
