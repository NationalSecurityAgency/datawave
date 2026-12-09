package datawave.ingest.mapreduce.job.count;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import org.apache.accumulo.core.client.Accumulo;
import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.crypto.CryptoFactoryLoader;
import org.apache.accumulo.core.data.ArrayByteSequence;
import org.apache.accumulo.core.data.ByteSequence;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.file.FileOperations;
import org.apache.accumulo.core.file.FileSKVIterator;
import org.apache.accumulo.core.iterators.SortedKeyValueIterator;
import org.apache.accumulo.core.iteratorsImpl.IteratorBuilder;
import org.apache.accumulo.core.iteratorsImpl.IteratorConfigUtil;
import org.apache.accumulo.core.iteratorsImpl.system.EmptyIterator;
import org.apache.accumulo.core.iteratorsImpl.system.MultiIterator;
import org.apache.accumulo.core.iteratorsImpl.system.SystemIteratorUtil;
import org.apache.accumulo.core.iteratorsImpl.system.TimeSettingIterator;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.spi.crypto.CryptoEnvironment;
import org.apache.accumulo.core.spi.crypto.CryptoService;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.ByteWritable;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.log4j.Logger;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.io.Closer;

import datawave.scan.ScannerBuilder;

/** Each manifest line describes the active files of one tablet and its exclusive lower and inclusive upper row bounds. */
public class FieldIndexCountMapper extends Mapper<LongWritable,Text,Text,ByteWritable> {
    static final String PREFIX = "datawave.field.count.";
    static final ObjectMapper JSON = new ObjectMapper();

    static final String RETRY_OUTPUT = "retry";
    static final Text FALLBACK_CLIENT = new Text(PREFIX + "fallbackClient");

    enum Counters {
        TABLETS_WITH_MISSING_RFILES, TABLETS_SCANNED_IN_ACCUMULO
    }

    private static final Logger log = Logger.getLogger(FieldIndexCountMapper.class);
    private MultipleOutputs<Text,ByteWritable> outputs;

    private ConfigurationCopy table;
    private Authorizations auths;
    private byte[] defaultVisibility;
    private CryptoService crypto;
    private IteratorBuilder scanIterators;
    private AccumuloClient liveClient;
    private final Text event = new Text();
    private final ByteWritable retained = new ByteWritable();

    @Override
    protected void setup(Context context) throws IOException {
        Configuration conf = context.getConfiguration();
        Map<String,String> properties = JSON.readValue(context.getCredentials().getSecretKey(TableScanIterators.TABLE_PROPERTIES),
                        new TypeReference<Map<String,String>>() {});
        table = new ConfigurationCopy(DefaultConfiguration.getInstance());
        properties.forEach(table::set);
        auths = new Authorizations(conf.get(PREFIX + "auths").getBytes(StandardCharsets.UTF_8));
        defaultVisibility = table.get(Property.TABLE_DEFAULT_SCANTIME_VISIBILITY).getBytes(StandardCharsets.UTF_8);
        crypto = CryptoFactoryLoader.getServiceForClient(CryptoEnvironment.Scope.TABLE, table.getAllPropertiesWithPrefix(Property.TABLE_CRYPTO_PREFIX));
        scanIterators = TableScanIterators.build(table, TableId.of(conf.get(TableScanIterators.TABLE_ID)), conf.get(TableScanIterators.TABLE_NAME), auths);
        outputs = new MultipleOutputs<>(context);
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        try {
            outputs.close();
        } finally {
            if (liveClient != null) {
                liveClient.close();
            }
        }
    }

    public static class Tablet {
        public byte[] previous;
        public byte[] end;
        // Accumulo bulk imports can assign a logical timestamp to all keys in an RFile.
        public Map<String,Long> files = new LinkedHashMap<>();
    }

    @Override
    protected void map(LongWritable offset, Text line, Context context) throws IOException, InterruptedException {
        Tablet tablet = JSON.readValue(line.getBytes(), 0, line.getLength(), Tablet.class);
        Range bounds = new Range(tablet.previous == null ? null : new Text(tablet.previous), false, tablet.end == null ? null : new Text(tablet.end), true);
        context.setStatus("Scanning tablet " + bounds + " with " + tablet.files.size() + " RFiles");
        Path missing = scanFiles(tablet, bounds, context);
        if (missing == null) {
            return;
        }
        context.getCounter(Counters.TABLETS_WITH_MISSING_RFILES).increment(1);
        byte[] properties = context.getCredentials().getSecretKey(FALLBACK_CLIENT);
        if (properties == null) {
            log.warn("Deferring tablet after missing RFile " + missing);
            outputs.write(RETRY_OUTPUT, NullWritable.get(), line);
        } else {
            log.warn("Scanning " + bounds + " in Accumulo after missing RFile " + missing);
            context.setStatus("Scanning tablet " + bounds + " in Accumulo");
            scanAccumulo(bounds, properties, context);
            context.getCounter(Counters.TABLETS_SCANNED_IN_ACCUMULO).increment(1);
        }
    }

    private Path scanFiles(Tablet tablet, Range bounds, Context context) throws IOException, InterruptedException {
        Configuration conf = context.getConfiguration();
        ByteSequence family = new ArrayByteSequence("fi\0" + conf.get(PREFIX + "field"));
        try (Closer resources = Closer.create()) {
            List<SortedKeyValueIterator<Key,Value>> files = new ArrayList<>();
            for (Map.Entry<String,Long> file : tablet.files.entrySet()) {
                Path path = new Path(file.getKey());
                FileSKVIterator reader;
                try {
                    reader = FileOperations.getInstance().newReaderBuilder().forFile(path.toString(), path.getFileSystem(conf), conf, crypto)
                                    .withTableConfiguration(DefaultConfiguration.getInstance()).build();
                } catch (FileNotFoundException e) {
                    // All files must open before emitting any events. The entire range can still be retried.
                    return path;
                }
                resources.register(reader::close);
                files.add(file.getValue() == null ? reader : new TimeSettingIterator(reader, file.getValue()));
            }
            // Apply deletes across files and enforce visibility before counting distinct event identities.
            SortedKeyValueIterator<Key,Value> entries = SystemIteratorUtil.setupSystemScanIterators(new MultiIterator(files, false), Set.of(), auths,
                            defaultVisibility, table);
            try {
                entries = IteratorConfigUtil.loadIterators(entries, scanIterators);
            } catch (ReflectiveOperationException e) {
                throw new IOException("Unable to load source table scan iterators", e);
            }
            AgeOffComparison comparison = conf.get(AgeOffComparison.AS_OF) == null ? null : new AgeOffComparison(conf, entries, table);
            entries.seek(bounds, Set.of(family), true);
            while (entries.hasTop()) {
                emit(entries.getTopKey(), entries.getTopValue(), comparison, context);
                entries.next();
            }
        }
        return null;
    }

    private void scanAccumulo(Range bounds, byte[] serialized, Context context) throws IOException, InterruptedException {
        Configuration conf = context.getConfiguration();
        if (liveClient == null) {
            Properties properties = new Properties();
            properties.load(new ByteArrayInputStream(serialized));
            liveClient = Accumulo.newClient().from(properties).build();
        }
        try (Scanner scanner = ScannerBuilder.create(liveClient).setTableName(conf.get(TableScanIterators.TABLE_NAME)).setAuthorizations(auths).build()) {
            scanner.setRange(bounds);
            scanner.fetchColumnFamily(new Text("fi\0" + conf.get(PREFIX + "field")));
            TableScanIterators.setScanTime(scanner, table);
            // The comparison filters are used as predicates on entries already filtered by the tablet server.
            AgeOffComparison comparison = conf.get(AgeOffComparison.AS_OF) == null ? null : new AgeOffComparison(conf, EmptyIterator.EMPTY_ITERATOR, table);
            for (Map.Entry<Key,Value> entry : scanner) {
                emit(entry.getKey(), entry.getValue(), comparison, context);
            }
        }
    }

    private void emit(Key key, Value value, AgeOffComparison comparison, Context context) throws IOException, InterruptedException {
        eventIdentity(key, event);
        if (comparison != null) {
            retained.set(comparison.retained(key, value));
        }
        context.write(event, retained);
    }

    // FI qualifiers end in NUL datatype NUL uid. The indexed value may itself contain NUL.
    static void eventIdentity(Key key, Text event) throws IOException {
        ByteSequence cq = key.getColumnQualifierData();
        int uidSeparator = cq.length() - 1;
        while (uidSeparator >= 0 && cq.byteAt(uidSeparator) != 0) {
            uidSeparator--;
        }
        int typeSeparator = uidSeparator - 1;
        while (typeSeparator >= 0 && cq.byteAt(typeSeparator) != 0) {
            typeSeparator--;
        }
        if (typeSeparator < 0 || uidSeparator == typeSeparator + 1 || uidSeparator == cq.length() - 1) {
            throw new IOException("Missing datatype or UID in field index qualifier");
        }

        key.getRow(event);
        if (event.getLength() < 10 || event.getBytes()[8] != '_') {
            throw new IOException("Expected a dated shard row");
        }
        // Include the leading NUL so that different shard, datatype and UID tuples cannot collide.
        event.append(cq.getBackingArray(), cq.offset() + typeSeparator, cq.length() - typeSeparator);
    }
}
