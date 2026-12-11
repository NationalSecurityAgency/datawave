package datawave.ingest.mapreduce.job.reduce;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.SortedSet;
import java.util.regex.Pattern;

import org.apache.accumulo.core.client.PluginEnvironment;
import org.apache.accumulo.core.client.SampleNotPresentException;
import org.apache.accumulo.core.client.sample.SamplerConfiguration;
import org.apache.accumulo.core.conf.AccumuloConfiguration;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.iterators.IteratorUtil;
import org.apache.accumulo.core.iterators.SortedKeyValueIterator;
import org.apache.accumulo.core.iteratorsImpl.conf.ColumnSet;
import org.apache.accumulo.core.iteratorsImpl.conf.ColumnToClassMapping;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.spi.common.ServiceEnvironment;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.apache.log4j.Logger;

import com.google.common.base.Splitter;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Multimap;
import com.google.common.collect.Sets;

import datawave.ingest.mapreduce.job.TableConfigurationUtil;

@SuppressWarnings("deprecation")
public abstract class AggregatingReducer<IK,IV,OK,OV> extends Reducer<IK,IV,OK,OV> {

    public static final String INGEST_VALUE_DEDUP_BY_TIMESTAMP_KEY = "ingest.value.dedup.by.timestamp";

    public static final String INGEST_VALUE_DEDUP_AGGREGATION_KEY = "ingest.value.dedup.aggregation";

    // this property can turn off the aggregation in the reducer for a specific table
    public static final String USE_AGGREGATOR_PROPERTY = ".table.aggregate";
    public static final String PROPERTY_REGEX_FOR_AGGREGATOR = "\\.(.+)\\.(\\d+)\\.(.+)";

    public static Pattern namePattern = Pattern.compile("table\\.iterator\\.(majc|minc)\\.(\\w+)");

    public static Pattern optionPattern = Pattern.compile("table\\.iterator\\.(majc|minc)\\.(\\w+)\\.opt\\.(\\w+)");

    public static Text ALL_COLUMN_FAMILIES = new Text("*");

    public static final long MILLISPERDAY = 1000l * 60l * 60l * 24l;

    // Map of table names to aggregator map. The embedded map is a map of column families to aggregator instances
    protected Map<Text,SortedSet<CustomColumnToClassMapping>> combiners = new HashMap<>();
    protected Map<Text,Boolean> useAggregators = new HashMap<>();
    protected HashSet<Text> noTSDedupTables = new HashSet<>();
    protected HashSet<Text> TSDedupTables = new HashSet<>();

    /**
     * Memoized per-table aggregator evaluation, populated on first use of each table name by {@link #getTableAggregatorConfig(Text)}.
     */
    protected final Map<Text,TableAggregatorConfig> tableAggregatorConfigs = new HashMap<>();

    /**
     * The most recently returned entry of {@link #tableAggregatorConfigs}. Reducer input is sorted, so consecutive keys usually share a table and can skip the
     * map lookup.
     */
    protected TableAggregatorConfig lastTableAggregatorConfig = null;

    TableConfigurationUtil tcu;

    private static final Logger log = Logger.getLogger(AggregatingReducer.class);

    /**
     * Setup the reducer. Delegates to setup(Configuration)
     *
     * @param context
     *            the context
     */
    @Override
    protected final void setup(Context context) throws IOException, InterruptedException {
        super.setup(context);
        setup(context.getConfiguration());
    }

    /**
     * Allow setup method that can be executed manually
     *
     * @param conf
     *            the configuration
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    public void setup(Configuration conf) throws IOException, InterruptedException {
        // the table settings below are about to be (re)read, so drop any evaluation of the previous ones
        tableAggregatorConfigs.clear();
        lastTableAggregatorConfig = null;

        /*
         * Grab the tables that do not require timestamp deduping, but require aggregating
         */
        tcu = new TableConfigurationUtil(conf);
        tcu.setTableItersPrioritiesAndOpts();
        String[] tables = conf.getStrings(INGEST_VALUE_DEDUP_AGGREGATION_KEY);
        if (tables != null) {
            for (String table : tables) {
                noTSDedupTables.add(new Text(table));
            }
        }
        /*
         * Grab tables that will be deduped by timestamp
         */
        tables = conf.getStrings(INGEST_VALUE_DEDUP_BY_TIMESTAMP_KEY);
        if (tables != null) {
            for (String table : tables) {
                TSDedupTables.add(new Text(table));
            }
        }
        configureReductionInterface(conf);

        // turn off aggregation for tables so configured
        for (String table : TableConfigurationUtil.getJobOutputTableNames(conf)) {
            useAggregators.put(new Text(table), conf.getBoolean(table + USE_AGGREGATOR_PROPERTY, true));
        }

    }

    /**
     * Reads information from the supplied job configuration ({@code conf}) and finds any configured aggregators. If any are found, the classes are instantiated
     * here and added to a list of lookups per table. If multiple aggregators are configured for a table, and they overlap in terms of which keys they accept,
     * then they will be applied in priority order.
     *
     * @param conf
     *            the configuration
     */
    private void configureReductionInterface(Configuration conf) {
        // Build a map of table => sorted sets of aggregator options (in increasing priority order for
        // each set of aggregator options).
        configureAggregators(conf);

        configureCombiners(conf);

    }

    protected void configureCombiners(Configuration conf) {

        // Now construct the aggregator classes that are specified in the configuration, and add them
        // to a map of table => priority list of column=>class mappings. Users can just call the
        // method getAggregator with a key, and get back a list of aggregators that should be applied
        // to the corresponding value. The return list aggregators should be applied in order.
        Set<String> tables = TableConfigurationUtil.getJobOutputTableNames(conf);
        for (String table : tables) {
            Map<Integer,Map<String,String>> priorityOptions = tcu.getTableCombiners(table);
            if (priorityOptions != null) {
                SortedSet<CustomColumnToClassMapping> list = Sets.newTreeSet();
                for (Integer priority : priorityOptions.keySet()) {
                    Map<String,String> options = Maps.newHashMap();

                    options.putAll(priorityOptions.get(priority));

                    String clazz = options.get(TableConfigurationUtil.ITERATOR_CLASS_MARKER);
                    if (null == clazz) {
                        throw new RuntimeException(
                                        "Unable to instantiate combiner class. Config item 'iterclass' not present " + priority + " " + options.entrySet());
                    }
                    log.info("configuring iterator (combiner) " + clazz + " for table " + table);

                    options.remove(TableConfigurationUtil.ITERATOR_CLASS_MARKER);

                    CustomColumnToClassMapping mapping;
                    try {

                        Combiner myCombiner = null;

                        final String columnStr = options.get("columns");

                        if (null != columnStr) {
                            List<String> columns = Lists.newArrayList(Splitter.on(",").split(columnStr));

                            Map<String,Entry<Map<String,String>,String>> columnMap = Maps.newHashMap();

                            for (String column : columns) {
                                columnMap.put(ColumnSet.encodeColumns(new Text(column), null), Maps.immutableEntry(options, clazz));
                            }

                            mapping = new CustomColumnToClassMapping(columnMap, priority);

                        } else {
                            mapping = new CustomColumnToClassMapping(priority, clazz);
                            myCombiner = mapping.getObject(CustomColumnToClassMapping.ALL_CF_KEY);
                            options.put("all", "true");
                            myCombiner.init(null, options, new CustomColumnToClassMapping.StubbedIteratorEnvironment());
                        }

                        list.add(mapping);

                    } catch (InstantiationException | IllegalAccessException | ClassNotFoundException | IOException | NoSuchMethodException
                                    | InvocationTargetException e) {
                        throw new RuntimeException("Unable to instantiate aggregator class for one of " + options + "for " + table + ": " + e.getMessage(), e);
                    }

                }
                combiners.put(new Text(table), list);
            }
        }

    }

    protected void configureAggregators(Configuration conf) {

        // Now construct the aggregator classes that are specified in the configuration, and add them
        // to a map of table => priority list of column=>class mappings. Users can just call the
        // method getAggregator with a key, and get back a list of aggregators that should be applied
        // to the corresponding value. The return list aggregators should be applied in order.
        Set<String> tables = tcu.getJobOutputTableNames(conf);
        for (String table : tables) {
            log.info(table);

            Map<Integer,Map<String,String>> priorityOptions = tcu.getTableAggregators(table);
            if (priorityOptions != null) {
                SortedSet<CustomColumnToClassMapping> list = Sets.newTreeSet();
                for (Entry<Integer,Map<String,String>> entry : priorityOptions.entrySet()) {

                    Map<String,String> options = entry.getValue();
                    CustomColumnToClassMapping mapping = new CustomColumnToClassMapping(entry.getKey(), options);
                    list.add(mapping);
                }
                combiners.put(new Text(table), list);
            }
        }

    }

    /**
     * Cleanup method which delegates to finish
     *
     * @param context
     *            the context
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    @Override
    protected final void cleanup(Context context) throws IOException, InterruptedException {
        super.cleanup(context);
        finish(context);
    }

    /**
     * A cleanup method that can be executed manually. Default implementation does nothing.
     *
     * @param context
     *            the context
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    public void finish(TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        // NOOP
    }

    /**
     * This method is called once for each key. This method delegates to the doReduce method.
     *
     * @param key
     *            the key
     * @param values
     *            a set of values
     * @param context
     *            the context
     */
    @Override
    protected final void reduce(IK key, Iterable<IV> values, Context context) throws IOException, InterruptedException {
        doReduce(key, values, context);
    }

    /**
     * This method is called once for each key. Most applications will define their reduce class by overriding this method. The default implementation is an
     * identity function.
     *
     * @param key
     *            the key
     * @param values
     *            list of values
     * @param context
     *            the context
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    @SuppressWarnings("unchecked")
    public void doReduce(IK key, Iterable<IV> values, TaskInputOutputContext<?,?,OK,OV> context) throws IOException, InterruptedException {
        for (IV value : values) {
            context.write((OK) key, (OV) value);
        }
    }

    /**
     * Can be used to execute this process manually
     *
     * @param entries
     *            the map of entries
     * @param ctx
     *            the context
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    public void reduce(Multimap<IK,IV> entries, TaskInputOutputContext<?,?,OK,OV> ctx) throws IOException, InterruptedException {
        for (IK key : entries.keySet()) {
            Collection<IV> values = entries.get(key);
            this.doReduce(key, values, ctx);
        }
    }

    /**
     * Write the output to the context
     *
     * @param key
     *            the event key
     * @param value
     *            the value
     * @param ctx
     *            the context
     * @throws IOException
     *             if there is an issue with read or write
     * @throws InterruptedException
     *             if the thread is interrupted
     */
    protected void writeToContext(OK key, OV value, TaskInputOutputContext<?,?,OK,OV> ctx) throws IOException, InterruptedException {
        ctx.write(key, value);
    }

    /**
     * Determines whether aggregation should be performed, regardless whether any aggregators are configured.
     *
     * @param table
     *            the table
     * @return true if aggregation should be performed, false otherwise
     */
    protected boolean useAggregators(Text table) {
        return (useAggregators.get(table) != null ? useAggregators.get(table) : true);
    }

    /**
     * Gets the aggregators that should be applied to the value(s) associated with {@code key}. The aggregators in the list should be applied in order.
     *
     * @param table
     *            the table name from which {@code key} was retrieved
     * @param key
     *            the key to use for locating a set of aggregators that apply to the values for key
     * @return a list (either empty or filled, but never null) of aggregators to apply to the values for {@code key}
     */
    protected List<Combiner> getAggregators(Text table, Key key) {
        SortedSet<CustomColumnToClassMapping> mappings = combiners.get(table);
        ArrayList<Combiner> aggList = new ArrayList<>();
        if (mappings != null) {
            for (CustomColumnToClassMapping mapping : mappings) {
                Combiner agg = mapping.getObject(key);
                if (agg != null)
                    aggList.add(agg);
            }
        }
        return aggList;
    }

    /**
     * Returns the aggregator evaluation for {@code table}, computing and memoizing it on first use. This combines {@link #useAggregators(Text)}, the timestamp
     * dedup tables and {@link #getAggregators(Text, Key)} so that a reducer can evaluate them once per table rather than once per key. A table listed in both
     * {@link #TSDedupTables} and {@link #noTSDedupTables} does not use timestamp deduping. The evaluation reflects the configuration read by the last call to
     * {@link #setup(Configuration)}.
     *
     * @param table
     *            the table name
     * @return the memoized aggregator evaluation for the table, never null
     */
    protected TableAggregatorConfig getTableAggregatorConfig(Text table) {
        TableAggregatorConfig config = lastTableAggregatorConfig;
        if (config != null && config.getTable().equals(table)) {
            return config;
        }
        config = tableAggregatorConfigs.get(table);
        if (config == null) {
            // copy the name: the caller's Text is mutable, and a BulkIngestKey's table name may be reset or shared with other keys
            Text tableCopy = new Text(table);
            config = new TableAggregatorConfig(tableCopy, useAggregators(table), TSDedupTables.contains(table) && !noTSDedupTables.contains(table),
                            combiners.get(table));
            tableAggregatorConfigs.put(tableCopy, config);
        }
        lastTableAggregatorConfig = config;
        return config;
    }

    /**
     * The aggregation settings for a single table: whether aggregation applies at all, whether aggregated keys are deduped by timestamp rather than reduced by
     * their combiners, and the table's combiners.
     */
    protected static class TableAggregatorConfig {
        private final Text table;
        private final boolean useAggregators;
        private final boolean useTSDedup;
        // searched per key when a mapping is column specific; null otherwise
        private final SortedSet<CustomColumnToClassMapping> mappings;
        // the result for every key when no mapping is column specific; null otherwise
        private final List<Combiner> fixedAggregators;

        protected TableAggregatorConfig(Text table, boolean useAggregators, boolean useTSDedup, SortedSet<CustomColumnToClassMapping> mappings) {
            this.table = table;
            this.useAggregators = useAggregators;
            this.useTSDedup = useTSDedup;
            if (mappings == null || mappings.isEmpty()) {
                this.mappings = null;
                this.fixedAggregators = Collections.emptyList();
            } else if (mappings.stream().noneMatch(CustomColumnToClassMapping::isColumnSpecific)) {
                // every mapping returns its all column families combiner (or nothing) for any key, so resolve them once
                this.mappings = null;
                this.fixedAggregators = Collections.unmodifiableList(collectAggregators(mappings, CustomColumnToClassMapping.ALL_CF_KEY));
            } else {
                this.mappings = mappings;
                this.fixedAggregators = null;
            }
        }

        public Text getTable() {
            return table;
        }

        public boolean useAggregators() {
            return useAggregators;
        }

        public boolean useTSDedup() {
            return useTSDedup;
        }

        /**
         * Gets the aggregators that should be applied to the value(s) associated with {@code key}, in the order they should be applied. This is
         * {@link AggregatingReducer#getAggregators(Text, Key)} for this table, without the per-key table lookup. A table whose combiners do not depend on the
         * key's columns returns the same shared list for every key, so callers must not modify the returned list.
         *
         * @param key
         *            the key to use for locating a set of aggregators that apply to the values for key
         * @return a list (either empty or filled, but never null) of aggregators to apply to the values for {@code key}
         */
        public List<Combiner> getAggregators(Key key) {
            if (fixedAggregators != null) {
                return fixedAggregators;
            }
            return collectAggregators(mappings, key);
        }

        private static List<Combiner> collectAggregators(SortedSet<CustomColumnToClassMapping> mappings, Key key) {
            List<Combiner> aggList = new ArrayList<>(mappings.size());
            for (CustomColumnToClassMapping mapping : mappings) {
                Combiner agg = mapping.getObject(key);
                if (agg != null) {
                    aggList.add(agg);
                }
            }
            return aggList;
        }
    }

    /**
     * Helper class that, given a {@link Key}, determines which aggregator, if any, should be used to aggregate multiple values for that key.
     */
    protected static class CustomColumnToClassMapping extends ColumnToClassMapping<Combiner> implements Comparable<CustomColumnToClassMapping> {
        private static final String ALL_CF_STR = "*";
        protected static final Key ALL_CF_KEY = new Key("", ALL_CF_STR);
        protected Integer priority;
        private boolean columnSpecific = false;

        public CustomColumnToClassMapping(Integer priority, Map<String,String> opts) {
            super();

            // This logic is copied from the parent constructor, but we need to since the parent
            // uses AccumuloClassLoader and we don't have that available on our class path.
            for (Entry<String,String> entry : opts.entrySet()) {
                String column = entry.getKey();

                final String className = entry.getValue();

                Pair<Text,Text> pcic;
                if (ALL_CF_STR.equals(column)) {
                    pcic = Pair.of(ALL_CF_KEY.getColumnFamily(), null);
                } else {
                    org.apache.accumulo.core.util.Pair<Text,Text> columnSetPair = ColumnSet.decodeColumns(column);
                    pcic = Pair.of(columnSetPair.getFirst(), columnSetPair.getSecond());
                }

                Combiner agg = null;

                try {
                    Class<? extends Combiner> clazz = Class.forName(className).asSubclass(Combiner.class);
                    log.info("configuring iterator (aggregator) " + clazz);

                    agg = clazz.getDeclaredConstructor().newInstance();

                } catch (InstantiationException | IllegalAccessException | ClassNotFoundException | NoSuchMethodException | InvocationTargetException e) {
                    throw new RuntimeException(e);
                }

                if (pcic.getRight() == null) {
                    addObject(pcic.getLeft(), agg);
                } else {
                    addObject(pcic.getLeft(), pcic.getRight(), agg);
                }
            }

            this.priority = priority;
        }

        public CustomColumnToClassMapping(Map<String,Entry<Map<String,String>,String>> columnMap, Integer priority) {
            super();

            // This logic is copied from the parent constructor, but we need to since the parent
            // uses AccumuloClassLoader and we don't have that available on our class path.
            for (Entry<String,Entry<Map<String,String>,String>> entry : columnMap.entrySet()) {
                String column = entry.getKey();
                Entry<Map<String,String>,String> clazzOptions = entry.getValue();

                final String className = clazzOptions.getValue();

                Pair<Text,Text> pcic;
                if (ALL_CF_STR.equals(column)) {
                    pcic = Pair.of(ALL_CF_KEY.getColumnFamily(), null);
                } else {
                    org.apache.accumulo.core.util.Pair<Text,Text> columnSetPair = ColumnSet.decodeColumns(column);
                    pcic = Pair.of(columnSetPair.getFirst(), columnSetPair.getSecond());
                }

                Combiner agg = null;

                try {
                    Class<? extends Combiner> clazz = Class.forName(className).asSubclass(Combiner.class);

                    agg = clazz.getDeclaredConstructor().newInstance();
                    // init with a stubbed-out class so that an upcoming call to env.getConfig in Combiner will not throw a NPE
                    agg.init(null, clazzOptions.getKey(), new StubbedIteratorEnvironment());

                } catch (InstantiationException | IllegalAccessException | ClassNotFoundException | IOException | NoSuchMethodException
                                | InvocationTargetException e) {
                    throw new RuntimeException(e);
                }

                if (pcic.getRight() == null) {
                    addObject(pcic.getLeft(), agg);
                } else {
                    addObject(pcic.getLeft(), pcic.getRight(), agg);
                }
            }

            this.priority = priority;
        }

        public CustomColumnToClassMapping(Integer priority, String className)
                        throws InstantiationException, IllegalAccessException, ClassNotFoundException, NoSuchMethodException, InvocationTargetException {
            super();

            Class<? extends Combiner> clazz = Class.forName(className).asSubclass(Combiner.class);

            addObject(ALL_CF_KEY.getColumnFamily(), clazz.getDeclaredConstructor().newInstance());

            this.priority = priority;
        }

        @Override
        protected void addObject(Text colf, Combiner obj) {
            super.addObject(colf, obj);
            if (ALL_CF_KEY.compareColumnFamily(colf) != 0) {
                columnSpecific = true;
            }
        }

        @Override
        protected void addObject(Text colf, Text colq, Combiner obj) {
            super.addObject(colf, colq, obj);
            columnSpecific = true;
        }

        /**
         * Determines whether {@link #getObject(Key)} can return different combiners for different keys. A mapping registered only on the all column families
         * entry ({@code *}), or on nothing, returns the same result for every key.
         *
         * @return true if any combiner is registered on a specific column family or column, false otherwise
         */
        public boolean isColumnSpecific() {
            return columnSpecific;
        }

        @Override
        public Combiner getObject(Key key) {
            Combiner aggregator = super.getObject(key);
            // If we didn't find a match on anything else, then try the "ALL_CF_KEY"
            // key in case there is an aggregator specified to run on all column
            // families.
            if (aggregator == null) {
                aggregator = super.getObject(ALL_CF_KEY);
            }
            return aggregator;
        }

        @Override
        public int compareTo(CustomColumnToClassMapping o) {
            return priority.compareTo(o.priority);
        }

        private static class StubbedIteratorEnvironment implements IteratorEnvironment {

            // Need this ctor for testing, to overcome javassist.CannotCompileException issue on Java 11
            StubbedIteratorEnvironment() {}

            @Override
            public AccumuloConfiguration getConfig() {
                return null;
            }

            @Override
            public SortedKeyValueIterator<Key,Value> reserveMapFileReader(String mapFileName) throws IOException {
                return null;
            }

            @Override
            public IteratorUtil.IteratorScope getIteratorScope() {
                return null;
            }

            @Override
            public boolean isUserCompaction() {
                return false;
            }

            @Override
            public ServiceEnvironment getServiceEnv() {
                return null;
            }

            @Override
            public PluginEnvironment getPluginEnv() {
                return null;
            }

            @Override
            public TableId getTableId() {
                return null;
            }

            @Override
            public boolean isFullMajorCompaction() {
                return false;
            }

            @Override
            public Authorizations getAuthorizations() {
                throw new UnsupportedOperationException();
            }

            @Override
            public IteratorEnvironment cloneWithSamplingEnabled() {
                throw new SampleNotPresentException();
            }

            @Override
            public boolean isSamplingEnabled() {
                return false;
            }

            @Override
            public SamplerConfiguration getSamplerConfiguration() {
                return null;
            }

            @Override
            public void registerSideChannel(SortedKeyValueIterator<Key,Value> iter) {

            }
        }
    }
}
