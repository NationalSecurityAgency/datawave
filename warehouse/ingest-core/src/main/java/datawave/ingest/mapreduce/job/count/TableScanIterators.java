package datawave.ingest.mapreduce.job.count;

import java.io.IOException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.clientImpl.ClientServiceEnvironmentImpl;
import org.apache.accumulo.core.conf.ConfigurationCopy;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.conf.Property;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.thrift.IterInfo;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.iterators.IteratorUtil.IteratorScope;
import org.apache.accumulo.core.iterators.user.AgeOffFilter;
import org.apache.accumulo.core.iteratorsImpl.ClientIteratorEnvironment;
import org.apache.accumulo.core.iteratorsImpl.IteratorBuilder;
import org.apache.accumulo.core.iteratorsImpl.IteratorConfigUtil;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.util.ConfigurationImpl;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;

import datawave.iterators.filter.AgeOffConfigParams;
import datawave.iterators.filter.ConfigurableAgeOffFilter;

/** Snapshot the source table's scan configuration for workers that read RFiles without a tablet server. */
final class TableScanIterators {
    static final Text TABLE_PROPERTIES = new Text(FieldIndexCountMapper.PREFIX + "tableProperties");
    static final String TABLE_ID = FieldIndexCountMapper.PREFIX + "tableId";
    static final String TABLE_NAME = FieldIndexCountMapper.PREFIX + "tableName";

    static void configure(Job job, Map<String,String> effective, Set<Path> policyPaths, long scanStart) throws IOException {
        Map<String,String> properties = new HashMap<>();
        effective.forEach((key, value) -> {
            if (key.startsWith(Property.TABLE_PREFIX.getKey())) {
                properties.put(key, value);
            }
        });
        Map<String,Map<String,String>> options = new HashMap<>();
        for (IterInfo iterator : IteratorConfigUtil.parseIterConf(IteratorScope.scan, List.of(), options, new ConfigurationCopy(properties))) {
            String prefix = Property.TABLE_ITERATOR_SCAN_PREFIX.getKey() + iterator.iterName + ".opt.";
            String clock = scanTimeOption(iterator.className);
            if (clock != null) {
                properties.putIfAbsent(prefix + clock, Long.toString(scanStart));
            }
            if (iterator.className.equals(ConfigurableAgeOffFilter.class.getName())) {
                String xml = properties.get(prefix + AgeOffConfigParams.FILTER_CONFIG);
                if (xml != null) {
                    Path path = new Path(xml);
                    path = path.getFileSystem(job.getConfiguration()).makeQualified(path);
                    properties.put(prefix + AgeOffConfigParams.FILTER_CONFIG, path.toString());
                    policyPaths.add(path);
                }
            }
        }
        // Iterator options, table custom properties, and crypto settings may contain sensitive values.
        job.getCredentials().addSecretKey(TABLE_PROPERTIES, FieldIndexCountMapper.JSON.writeValueAsBytes(properties));
    }

    static void setScanTime(Scanner scanner, ConfigurationCopy table) {
        Map<String,Map<String,String>> options = new HashMap<>();
        for (IterInfo iterator : IteratorConfigUtil.parseIterConf(IteratorScope.scan, List.of(), options, table)) {
            String clock = scanTimeOption(iterator.className);
            if (clock != null) {
                scanner.updateScanIteratorOption(iterator.iterName, clock, options.get(iterator.iterName).get(clock));
            }
        }
    }

    private static String scanTimeOption(String className) {
        if (className.equals(ConfigurableAgeOffFilter.class.getName())) {
            return AgeOffConfigParams.SCAN_START_TIMESTAMP;
        }
        return className.equals(AgeOffFilter.class.getName()) ? "currentTime" : null;
    }

    static IteratorBuilder build(ConfigurationCopy table, TableId id, String name, Authorizations auths) {
        ConfigurationImpl tableConfig = new ConfigurationImpl(table);
        ClientServiceEnvironmentImpl services = new ClientServiceEnvironmentImpl(null) {
            @Override
            public Configuration getConfiguration() {
                return new ConfigurationImpl(DefaultConfiguration.getInstance());
            }

            @Override
            public Configuration getConfiguration(TableId tableId) {
                if (!id.equals(tableId)) {
                    throw new IllegalArgumentException("No configuration for table " + tableId);
                }
                return tableConfig;
            }

            @Override
            public String getTableName(TableId tableId) {
                if (!id.equals(tableId)) {
                    throw new IllegalArgumentException("Unknown table " + tableId);
                }
                return name;
            }
        };
        IteratorEnvironment env = new ClientIteratorEnvironment.Builder().withScope(IteratorScope.scan).withTableId(id).withAuthorizations(auths)
                        .withEnvironment(services).build();
        return IteratorConfigUtil.loadIterConf(IteratorScope.scan, List.of(), Map.of(), table).env(env).build();
    }

    private TableScanIterators() {}
}
