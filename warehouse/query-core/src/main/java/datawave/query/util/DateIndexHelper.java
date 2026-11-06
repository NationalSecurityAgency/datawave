package datawave.query.util;

import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.BitSet;
import java.util.Date;
import java.util.HashSet;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeMap;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchScanner;
import org.apache.accumulo.core.client.IteratorSetting;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.hadoop.io.Text;
import org.apache.log4j.Logger;
import org.springframework.beans.BeansException;
import org.springframework.cache.CacheManager;
import org.springframework.cache.annotation.Cacheable;
import org.springframework.cache.annotation.EnableCaching;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ApplicationContextAware;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

import com.github.benmanes.caffeine.cache.Cache;
import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;

import datawave.ingest.mapreduce.handler.dateindex.DateIndexUtil;
import datawave.query.index.lookup.RangeStream.NumShardFinder;
import datawave.security.util.ScannerHelper;
import datawave.table.constants.TableName;
import datawave.util.StringUtils;

/**
 * <p>
 * Helper class to fetch data from the date index.
 * </p>
 * <table border="1">
 * <caption>DateIndex</caption>
 * <tr>
 * <th>Schema Type</th>
 * <th>Use</th>
 * <th>Row</th>
 * <th>Column Family</th>
 * <th>Column Qualifier</th>
 * <th>Value</th>
 * </tr>
 * <tr>
 * <td>date index</td>
 * <td>mapping date to event date/time or shard</td>
 * <td>date (yyyyMMdd)</td>
 * <td>type (e.g. ACTIVITY)</td>
 * <td>date\0datatype\0field (yyyyMMdd event time \0 datatype \0 field name)</td>
 * <td>shard bit string (see java.util.BitSet)</td>
 * </tr>
 * </table>
 *
 *
 *
 */
@Configuration
@EnableCaching
@Component("dateIndexHelper")
public class DateIndexHelper implements ApplicationContextAware {
    private static final Logger log = Logger.getLogger(DateIndexHelper.class);

    public static final String NULL_BYTE = "\0";

    private static final Joiner joiner = Joiner.on(',');

    protected AccumuloClient client;

    protected String dateIndexTableName;
    protected String metadataTableName;
    protected Set<Authorizations> auths;
    protected int numQueryThreads;

    private NumShardFinder numShardFinder;

    protected float collapseDatePercentThreshold;
    protected boolean timeTravel = false;

    protected boolean useIterator = false;

    protected ApplicationContext applicationContext;

    @Override
    public void setApplicationContext(ApplicationContext applicationContext) throws BeansException {
        this.applicationContext = applicationContext;
        log.warn("applicationcontextaware setting of applicationContext:" + applicationContext);
    }

    public void setTimeTravel(boolean timeTravel) {
        this.timeTravel = timeTravel;
    }

    public String getDateIndexTableName() {
        return dateIndexTableName;
    }

    public String getMetadataTableName() {
        return metadataTableName;
    }

    public AccumuloClient getClient() {
        return client;
    }

    public Set<Authorizations> getAuths() {
        return auths;
    }

    public int getNumQueryThreads() {
        return numQueryThreads;
    }

    public float getCollapseDatePercentThreshold() {
        return collapseDatePercentThreshold;
    }

    public boolean isTimeTravel() {
        return timeTravel;
    }

    public ApplicationContext getApplicationContext() {
        return applicationContext;
    }

    protected DateIndexHelper() {}

    public static DateIndexHelper getInstance() {
        log.warn("DateIndexHelper created outside of dependency-injection context. This is fine for unit testing, but this is an error in production code");
        if (log.isDebugEnabled())
            log.debug("DateIndexHelper created outside of dependency-injection context. This is fine for unit testing, but this is an error in production code",
                            new Exception("exception for debug purposes"));
        return new DateIndexHelper();
    }

    /**
     * Initializes the instance with a provided update interval.
     *
     * @param client
     *            A client connection to Accumulo
     * @param dateIndexTableName
     *            The name of the date index table
     * @param auths
     *            Any {@link Authorizations} to use
     * @param numQueryThreads
     *            number of query threads
     * @param collapseDatePercentThreshold
     *            the date percent threshold
     * @return the instance
     */
    public DateIndexHelper initialize(AccumuloClient client, String dateIndexTableName, Set<Authorizations> auths, int numQueryThreads,
                    float collapseDatePercentThreshold) {
        return initialize(client, dateIndexTableName, TableName.METADATA, auths, numQueryThreads, collapseDatePercentThreshold);
    }

    /**
     * Initialize using the configured metadata table to resolve the number of event shards for each day.
     */
    public DateIndexHelper initialize(AccumuloClient client, String dateIndexTableName, String metadataTableName, Set<Authorizations> auths,
                    int numQueryThreads, float collapseDatePercentThreshold) {
        if (dateIndexTableName == null || dateIndexTableName.isEmpty()) {
            log.warn("Attempting to create a date index helper however the date index table name is empty");
            return null;
        }

        this.client = client;
        this.dateIndexTableName = dateIndexTableName;
        this.metadataTableName = metadataTableName;
        this.numShardFinder = null;
        this.auths = auths;
        this.numQueryThreads = numQueryThreads;
        this.collapseDatePercentThreshold = collapseDatePercentThreshold;

        if (log.isTraceEnabled()) {
            log.trace("Constructor  connector: " + (client != null ? client.getClass().getCanonicalName() : client) + " with auths: " + auths
                            + " and date index table name: " + dateIndexTableName + "; " + numQueryThreads + " threads and " + collapseDatePercentThreshold
                            + " collapse date percent threshold");
        }
        return this;
    }

    public static class DateTypeDescription {
        final Set<String> fields = new HashSet<>();
        private String start;
        private String end;

        public void addField(String field) {
            this.fields.add(field);
        }

        public Set<String> getFields() {
            return fields;
        }

        public String[] getDateRange() {
            return new String[] {start, end};
        }

        /**
         * Method used to set the default values for the start and end date if none were found
         *
         * @param startDate
         *            the start date
         * @param endDate
         *            the end date
         */
        public void replaceNullDateRange(Date startDate, Date endDate) {
            if (start == null && startDate != null) {
                start = DateIndexUtil.format(startDate);
            }
            if (end == null && endDate != null) {
                end = DateIndexUtil.format(endDate);
            }
        }

        /**
         * Method that updates the start and end date if the provided date is beyond either bound
         *
         * @param date
         *            the date
         */
        public void ensureStartAndEndDateIsSet(String date) {
            Preconditions.checkNotNull(date, "expected date string to be not-null");
            if (start == null || date.compareTo(start) < 0) {
                start = date;
            }
            if (end == null || date.compareTo(end) > 0) {
                end = date;
            }
        }

        public Date getBeginDate() {
            try {
                return DateIndexUtil.getBeginDate(start);
            } catch (ParseException pe) {
                log.error("Malformed date in date index table, expected yyyyMMdd: " + start, pe);
                throw new IllegalStateException("Malformed date in date index table, expected yyyyMMdd: " + start, pe);
            }
        }

        public Date getEndDate() {
            try {
                return DateIndexUtil.getEndDate(end);
            } catch (ParseException pe) {
                log.error("Malformed date in date index table, expected yyyyMMdd: " + end, pe);
                throw new IllegalStateException("Malformed date in date index table, expected yyyyMMdd: " + end, pe);
            }
        }

        public String toString() {
            return "field: " + fields + ", dateRange[" + start + "," + end + "]";
        }

        public String serializeToString() {
            StringBuilder sb = new StringBuilder();
            sb.append(start).append(',');
            sb.append(end).append(',');
            sb.append(joiner.join(fields));
            return sb.toString();
        }

        public static DateTypeDescription deserializeFromString(String data) {
            String[] parts = data.split(",");

            DateTypeDescription description = new DateTypeDescription();
            description.ensureStartAndEndDateIsSet(parts[0]);
            description.ensureStartAndEndDateIsSet(parts[1]);
            for (int i = 2; i < parts.length; i++) {
                description.addField(parts[i]);
            }
            return description;
        }
    }

    /**
     * Get the date type description which includes the fields and the mapped date range.
     *
     * @param dateType
     *            date type
     * @param begin
     *            begin date
     * @param end
     *            end date
     * @param datatypeFilter
     *            data type filter
     * @return the date type description
     * @throws TableNotFoundException
     *             if the table is not found
     */
    @Cacheable(value = "getTypeDescription", key = "{#root.target.dateIndexTableName,#root.target.auths,#dateType,#begin,#end,#datatypeFilter}",
                    cacheManager = "dateIndexHelperCacheManager", sync = true)
    public DateTypeDescription getTypeDescription(String dateType, Date begin, Date end, Set<String> datatypeFilter) throws TableNotFoundException {
        log.debug("cache fault for getTypeDescription(" + dateIndexTableName + ", " + auths + ", " + dateType + ", " + begin + ", " + end + ", "
                        + datatypeFilter + ")");
        if (log.isTraceEnabled()) {
            this.showMeDaCache("before getTypeDescription");
        }
        long startTime = System.currentTimeMillis();

        // create date type description with default start and end values

        DateTypeDescription desc;
        Range range = createRange(begin, end);

        if (useIterator) {
            desc = getTypeDescriptionWithIterator(range, dateType, datatypeFilter);
        } else {
            desc = getTypeDescription(range, dateType, datatypeFilter);
        }

        // set default values if none were found
        desc.replaceNullDateRange(begin, end);

        if (log.isDebugEnabled()) {
            long endTime = System.currentTimeMillis();
            log.debug("getTypeDescription from table: " + dateIndexTableName + ", " + auths + ", " + dateType + ", " + begin + ", " + end + ", "
                            + datatypeFilter + " returned " + desc + " in " + (endTime - startTime) + "ms");
        }

        return desc;
    }

    protected DateTypeDescription getTypeDescriptionWithIterator(Range range, String dateType, Set<String> datatypeFilter) throws TableNotFoundException {
        try (Scanner scanner = ScannerHelper.createScanner(client, dateIndexTableName, auths)) {
            // scan from begin to end
            scanner.setRange(range);

            // restrict to our date type
            scanner.fetchColumnFamily(new Text(dateType));

            IteratorSetting setting = new IteratorSetting(50, "DateTypeDescriptionIterator", DateTypeDescriptionIterator.class);
            if (!datatypeFilter.isEmpty()) {
                setting.addOption(DateTypeDescriptionIterator.DATATYPE_FILTER, joiner.join(datatypeFilter));
            }
            scanner.addScanIterator(setting);

            DateTypeDescription desc = new DateTypeDescription();
            for (Entry<Key,Value> entry : scanner) {
                // should only have one entry
                desc = DateTypeDescription.deserializeFromString(new String(entry.getValue().get()));
            }
            return desc;
        }
    }

    protected DateTypeDescription getTypeDescription(Range range, String dateType, Set<String> datatypeFilter) throws TableNotFoundException {
        try (BatchScanner scanner = ScannerHelper.createBatchScanner(client, dateIndexTableName, auths, numQueryThreads)) {
            // scan from begin to end
            scanner.setRanges(Set.of(range));

            // restrict to our date type
            scanner.fetchColumnFamily(new Text(dateType));

            DateTypeDescription desc = new DateTypeDescription();
            for (Entry<Key,Value> entry : scanner) {
                Key k = entry.getKey();
                String[] parts = StringUtils.split(k.getColumnQualifier().toString(), '\0');
                if (datatypeFilter == null || datatypeFilter.isEmpty() || datatypeFilter.contains(parts[1])) {
                    desc.addField(parts[2]);
                    desc.ensureStartAndEndDateIsSet(parts[0]);
                }
            }
            return desc;
        }
    }

    /**
     * Get a comma delimited set of shards and days to be used as the SHARDS_AND_DAYS hint to support to the RangeStream.
     *
     * @param field
     *            Note this is not the datetype, but the specific field
     * @param begin
     *            The begin date for this field
     * @param end
     *            The end date for this field
     * @param rangeBegin
     *            The minimum shard to search
     * @param rangeEnd
     *            The maximum shard to search
     * @param datatypeFilter
     *            The data type filter
     * @return A string of comma delimited days and shards, order unspecified
     * @throws TableNotFoundException
     *             if the table is not found
     */
    @Cacheable(value = "getShardsAndDaysHint",
                    key = "{#root.target.dateIndexTableName,#root.target.metadataTableName,#root.target.auths,#root.target.collapseDatePercentThreshold,#field,#begin,#end,#rangeBegin,#rangeEnd,#datatypeFilter}",
                    cacheManager = "dateIndexHelperCacheManager", sync = true)
    public String getShardsAndDaysHint(String field, Date begin, Date end, Date rangeBegin, Date rangeEnd, Set<String> datatypeFilter)
                    throws TableNotFoundException {
        log.debug("cache fault for getShardsAndDaysHint(" + dateIndexTableName + ", " + auths + ", " + collapseDatePercentThreshold + ", " + field + ", "
                        + begin + ", " + end + ", " + rangeBegin + ", " + rangeEnd + ", " + datatypeFilter + ")");
        if (log.isTraceEnabled()) {
            this.showMeDaCache("before getShardsAndDaysHint");
        }
        long startTime = System.currentTimeMillis();
        if (log.isDebugEnabled()) {
            log.debug("timeTravel is " + this.timeTravel);
        }
        SimpleDateFormat format = new SimpleDateFormat("yyyyMMdd");
        String minShard = format.format(rangeBegin);
        String maxShard = format.format(rangeEnd);

        Range range = createRange(begin, end);
        TreeMap<String,BitSet> bitsets;
        if (useIterator) {
            bitsets = scanForShardsAndDaysWithIterator(range, field, datatypeFilter, minShard, maxShard);
        } else {
            bitsets = scanForShardsAndDays(range, field, datatypeFilter, minShard, maxShard);
        }

        StringBuilder builder = new StringBuilder();
        for (Map.Entry<String,BitSet> entry : bitsets.entrySet()) {
            appendToShardsAndDays(builder, entry.getValue(), entry.getKey());
        }

        String shardsAndDays = builder.toString();

        if (log.isDebugEnabled()) {
            long endTime = System.currentTimeMillis();
            log.debug("getShardsAndDaysHint from table: " + dateIndexTableName + ", " + auths + ", " + collapseDatePercentThreshold + ", " + field + ", "
                            + begin + ", " + end + ", " + rangeBegin + ", " + rangeEnd + ", " + datatypeFilter + " returned " + shardsAndDays + " in "
                            + (endTime - startTime) + "ms");
        }

        return shardsAndDays;
    }

    protected TreeMap<String,BitSet> scanForShardsAndDaysWithIterator(Range range, String field, Set<String> datatypeFilter, String minShard, String maxShard)
                    throws TableNotFoundException {
        TreeMap<String,BitSet> bitsets = new TreeMap<>();
        try (Scanner scanner = ScannerHelper.createScanner(client, dateIndexTableName, auths)) {
            scanner.setRange(range);

            IteratorSetting setting = new IteratorSetting(50, "ShardsAndDaysHint", DateIndexIterator.class);
            if (!datatypeFilter.isEmpty()) {
                setting.addOption(DateIndexIterator.DATATYPE_FILTER, joiner.join(datatypeFilter));
            }
            setting.addOption(DateIndexIterator.MINIMUM_DATE, minShard);
            setting.addOption(DateIndexIterator.MAXIMUM_DATE, maxShard);
            setting.addOption(DateIndexIterator.FIELD, field);
            setting.addOption(DateIndexIterator.TIME_TRAVEL_ENABLED, Boolean.toString(timeTravel));
            scanner.addScanIterator(setting);

            for (Entry<Key,Value> entry : scanner) {
                Key k = entry.getKey();
                String[] parts = StringUtils.split(k.getColumnQualifier().toString(), '\0');
                String date = parts[0];

                BitSet bits = BitSet.valueOf(entry.getValue().get());
                BitSet mappedBits = bitsets.get(date);
                if (mappedBits == null) {
                    bitsets.put(date, bits);
                } else {
                    mappedBits.or(bits);
                }
            }
        }
        return bitsets;
    }

    protected TreeMap<String,BitSet> scanForShardsAndDays(Range range, String field, Set<String> datatypeFilter, String minShard, String maxShard)
                    throws TableNotFoundException {
        TreeMap<String,BitSet> bitsets = new TreeMap<>();
        try (BatchScanner scanner = ScannerHelper.createBatchScanner(client, dateIndexTableName, auths, numQueryThreads)) {
            scanner.setRanges(Set.of(range));

            for (Entry<Key,Value> entry : scanner) {
                Key k = entry.getKey();
                String[] parts = k.getColumnQualifier().toString().split("\0");
                String date = parts[0];

                // If the event date is more than one day before the event actually happened,
                // then skip it, unless time-travel has been enabled.
                String[] columnFamilyParts = StringUtils.split(k.getColumnFamily().toString(), '\0');
                if (!timeTravel && columnFamilyParts.length > 0 && columnFamilyParts[0].equals("ACTIVITY")) {
                    try {
                        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyyMMdd");
                        String rowDateString = k.getRow().toString();
                        // the row may be sharded, so take the date portion which is before the underscore
                        if (rowDateString.contains("_")) {
                            // strip off the shard number part of the rowDate string
                            rowDateString = rowDateString.substring(0, rowDateString.indexOf('_'));
                        }
                        LocalDate rowDate = LocalDate.parse(rowDateString, formatter);
                        LocalDate shardDate = LocalDate.parse(date, formatter);
                        if (shardDate.isBefore(rowDate)) {
                            continue;
                        }
                    } catch (Exception ex) {
                        // likely a problem parsing the dates, Move on....
                        log.info("problem during delorean check", ex);
                    }
                }

                // If the date is outside the min and max shard, then continue to the next entry
                if (date.compareTo(minShard) < 0) {
                    continue;
                }
                if (date.compareTo(maxShard) > 0) {
                    continue;
                }

                if (parts[2].equals(field)) {
                    if (datatypeFilter == null || datatypeFilter.isEmpty() || datatypeFilter.contains(parts[1])) {
                        BitSet bits = BitSet.valueOf(entry.getValue().get());
                        BitSet mappedBits = bitsets.get(date);
                        if (mappedBits == null) {
                            bitsets.put(date, bits);
                        } else {
                            mappedBits.or(bits);
                        }
                    }
                }
            }
        }
        return bitsets;
    }

    protected Range createRange(Date begin, Date end) {
        return new Range(DateIndexUtil.format(begin), DateIndexUtil.format(end) + '~');
    }

    private synchronized NumShardFinder getNumShardFinder() {
        if (numShardFinder == null) {
            numShardFinder = new NumShardFinder(client, metadataTableName, null, null);
        }
        return numShardFinder;
    }

    private void appendToShardsAndDays(StringBuilder builder, BitSet bits, String date) {
        if (bits.isEmpty()) {
            return;
        }

        // BitSet.length() is the highest set shard plus one, not the number of shards in the day.
        // Preserve explicit shards when the count is unknown or an indexed shard exceeds that count.
        int numShards = getNumShardFinder().getNumShards(date);
        log.debug("numShards:" + numShards + ", bits.cardinality():" + bits.cardinality());
        if (numShards > 1 && bits.length() <= numShards && bits.cardinality() >= collapseDatePercentThreshold * numShards) {
            if (log.isDebugEnabled()) {
                log.debug("Collapsing shards for " + date + " down to just the date with " + bits.cardinality() + " of " + numShards + " shards marked");
            }
            if (builder.length() > 0) {
                builder.append(',');
            }
            builder.append(date);
        } else {
            if (log.isDebugEnabled()) {
                log.debug("Appending " + bits.cardinality() + " shards for " + date);
            }
            StringBuilder shard = new StringBuilder();
            shard.append(date).append('_');
            int baseShardLen = shard.length();

            for (int i = 0; i < bits.length(); i++) {
                if (bits.get(i)) {
                    shard.setLength(baseShardLen);
                    shard.append(i);
                    String shardString = shard.toString();
                    if (builder.length() > 0) {
                        builder.append(',');
                    }
                    builder.append(shardString);
                }
            }
        }
    }

    private void showMeDaCache(String when) {
        log.trace("from applicationContext:" + applicationContext);
        if (this.applicationContext != null) {
            CacheManager cacheManager = applicationContext.getBean("dateIndexHelperCacheManager", CacheManager.class);
            log.trace("beans are " + Arrays.toString(applicationContext.getBeanDefinitionNames()));
            if (cacheManager != null) {
                for (String cacheName : cacheManager.getCacheNames()) {
                    log.trace(when + " got " + cacheName);
                    Object nativeCache = cacheManager.getCache(cacheName).getNativeCache();
                    log.trace("nativeCache is a " + nativeCache);
                    Cache cache = (Cache) nativeCache;
                    Map map = cache.asMap();
                    log.trace("cache map is " + map);
                    log.trace("cache map size is " + map.size());
                    for (Object key : map.keySet()) {
                        log.trace("value for " + key + " is :" + map.get(key));
                    }
                }
            } else {
                log.trace(when + "CacheManager is " + cacheManager);
            }
        }
    }

    public void setUseIterator(boolean useIterator) {
        this.useIterator = useIterator;
    }

    public boolean isUseIterator() {
        return useIterator;
    }
}
