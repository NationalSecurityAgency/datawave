package datawave.ingest.mapreduce.job.count;

import static datawave.ingest.mapreduce.job.count.FieldIndexCountMapper.JSON;
import static datawave.ingest.mapreduce.job.count.FieldIndexCountMapper.PREFIX;

import java.io.IOException;
import java.io.Reader;
import java.nio.file.Files;
import java.time.Instant;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.TreeMap;

import org.apache.accumulo.core.conf.AccumuloConfiguration;
import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.iterators.IteratorUtil.IteratorScope;
import org.apache.accumulo.core.iterators.SortedKeyValueIterator;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;

import datawave.iterators.filter.AgeOffConfigParams;
import datawave.iterators.filter.ConfigurableAgeOffFilter;
import datawave.mr.bulk.BulkIteratorEnvironment;

/** Two independent ConfigurableAgeOffFilter instances applied to the same surviving FI keys. */
class AgeOffComparison {
    static final String AS_OF = PREFIX + "asOf";
    static final byte OLD = 1;
    static final byte NEW = 2;
    private static final Set<String> OPTIONS = Set.of(AgeOffConfigParams.TTL, AgeOffConfigParams.TTL_UNITS, AgeOffConfigParams.TTL_SHORT_CIRCUIT,
                    AgeOffConfigParams.FILTER_CONFIG, AgeOffConfigParams.ONLY_ON_USER_COMPACTION, AgeOffConfigParams.DISABLE_ON_NON_FULL_MAJC);

    private final ConfigurableAgeOffFilter oldFilter;
    private final ConfigurableAgeOffFilter newFilter;

    static Map<String,String> configure(Configuration conf, String oldFile, String newFile, String instant, Set<Path> policyPaths) throws IOException {
        long asOf = Instant.parse(instant).toEpochMilli();
        conf.setLong(AS_OF, asOf);
        Map<String,String> metadata = new TreeMap<>();
        metadata.put("asOf", Instant.ofEpochMilli(asOf).toString());
        metadata.put("old", configurePolicy(conf, "old", oldFile, policyPaths));
        metadata.put("new", configurePolicy(conf, "new", newFile, policyPaths));
        return metadata;
    }

    private static String configurePolicy(Configuration conf, String side, String file, Set<Path> policyPaths) throws IOException {
        Map<String,String> options = new TreeMap<>();
        if (!file.equals("off")) {
            Properties properties = new Properties();
            try (Reader reader = Files.newBufferedReader(java.nio.file.Path.of(file))) {
                properties.load(reader);
            }
            for (String name : properties.stringPropertyNames()) {
                if (!OPTIONS.contains(name)) {
                    throw new IllegalArgumentException("Unknown " + side + " age-off option: " + name);
                }
                options.put(name, properties.getProperty(name));
            }
            if (!new ConfigurableAgeOffFilter().validateOptions(options)) {
                throw new IllegalArgumentException("Invalid age-off options in " + file);
            }
            String xml = options.get(AgeOffConfigParams.FILTER_CONFIG);
            if (xml != null) {
                Path path = new Path(xml);
                path = path.getFileSystem(conf).makeQualified(path);
                policyPaths.add(path);
                options.put(AgeOffConfigParams.FILTER_CONFIG, path.toString());
            }
        }
        options.forEach((key, value) -> conf.set(PREFIX + side + "." + key, value));
        return options.isEmpty() ? "off" : JSON.writeValueAsString(options);
    }

    AgeOffComparison(Configuration conf, SortedKeyValueIterator<Key,Value> entries) throws IOException {
        ConfigurationCopy table = new ConfigurationCopy(conf.getPropsWithPrefix(PREFIX + "ruleTable."));
        IteratorEnvironment env = new BulkIteratorEnvironment(IteratorScope.majc) {
            @Override
            public AccumuloConfiguration getConfig() {
                return table;
            }

            @Override
            public boolean isFullMajorCompaction() {
                return true;
            }

            @Override
            public boolean isUserCompaction() {
                return true;
            }
        };
        oldFilter = filter(conf, "old", entries, env);
        newFilter = filter(conf, "new", entries, env);
    }

    private static ConfigurableAgeOffFilter filter(Configuration conf, String side, SortedKeyValueIterator<Key,Value> entries, IteratorEnvironment env)
                    throws IOException {
        Map<String,String> options = conf.getPropsWithPrefix(PREFIX + side + ".");
        if (options.isEmpty()) {
            return null;
        }
        options.put(AgeOffConfigParams.SCAN_START_TIMESTAMP, conf.get(AS_OF));
        ConfigurableAgeOffFilter filter = new ConfigurableAgeOffFilter();
        filter.init(entries, options, env);
        return filter;
    }

    byte retained(Key key, Value value) {
        int old = oldFilter == null || oldFilter.accept(key, value) ? OLD : 0;
        int proposed = newFilter == null || newFilter.accept(key, value) ? NEW : 0;
        return (byte) (old | proposed);
    }
}
