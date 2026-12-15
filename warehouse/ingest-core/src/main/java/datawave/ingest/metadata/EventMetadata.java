package datawave.ingest.metadata;

import static org.slf4j.LoggerFactory.getLogger;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.ObjLongConsumer;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.user.SummingCombiner;
import org.apache.hadoop.io.Text;
import org.slf4j.Logger;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;

import datawave.ingest.data.RawRecordContainer;
import datawave.ingest.data.Type;
import datawave.ingest.data.config.NormalizedContentInterface;
import datawave.ingest.data.config.ingest.AbstractContentIngestHelper;
import datawave.ingest.data.config.ingest.CompositeIngestHelperInterface;
import datawave.ingest.data.config.ingest.IndexOnlyIngestHelperInterface;
import datawave.ingest.data.config.ingest.IngestHelperInterface;
import datawave.ingest.data.config.ingest.TermFrequencyIngestHelperInterface;
import datawave.ingest.mapreduce.handler.DataTypeHandler;
import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.iterators.FrequencyMetadataAggregator;
import datawave.query.model.DateFrequencyMap;
import datawave.table.constants.MetadataColumnFamilyConstants;
import datawave.util.TextUtil;
import datawave.util.time.DateHelper;

/**
 * Object that summarizes the events that are processed by the EventMapper. This object extracts metadata about the events (i.e. fields, indexed fields, field
 * frequency, etc.) and creates mutations for a accumulo table with the format:
 * <p>
 * <br>
 * <table border="1">
 * <caption>EventMetadata</caption>
 * <tr>
 * <th>Schema Type</th>
 * <th>Use</th>
 * <th>Row</th>
 * <th>Column Family</th>
 * <th>Column Qualifier</th>
 * <th>Value</th>
 * </tr>
 * <tr>
 * <td>MetaData</td>
 * <td>Event Metadata</td>
 * <td>Field Name</td>
 * <td>'e'</td>
 * <td>DataType</td>
 * <td>NULL</td>
 * </tr>
 * <tr>
 * <td>MetaData</td>
 * <td>Index Metadata</td>
 * <td>Normalized Field Name</td>
 * <td>'i'</td>
 * <td>DataType\0NormalizerClass</td>
 * <td>NULL</td>
 * </tr>
 * <tr>
 * <td>MetaData</td>
 * <td>Reverse Index Metadata</td>
 * <td>Normalized Field Name</td>
 * <td>'ri'</td>
 * <td>DataType\0NormalizerClass</td>
 * <td>NULL</td>
 * </tr>
 * <tr>
 * <td>MetaData</td>
 * <td>Event Column Frequency</td>
 * <td>Field Name</td>
 * <td>'f'</td>
 * <td>DataType\0YYYMMDD</td>
 * <td>Count</td>
 * </tr>
 * <tr>
 * <td>Load Dates Table</td>
 * <td>Load Date Frequency (See LoadDateScanBuilder)</td>
 * <td>Field Name</td>
 * <td>Table Name</td>
 * <td>YYYYMMDD\0DataType</td>
 * <td>Count (See SummingCombiner.VARLEN)</td>
 * </tr>
 * </table>
 * <p>
 * The protected methods that {@code addEvent} calls are extension points: a subclass may override them to skip, change or add entries, or call them itself.
 * None of them is called once per value: a field's values are passed together, and {@link #updateLoadDateCounters} is called once for each run of consecutive
 * values with the same indexed field name.
 */
public class EventMetadata implements RawRecordMetadata {

    private static final Logger log = getLogger(EventMetadata.class);
    private final Text metadataTableName;
    private final Text loadDatesTableName;

    private final MetadataWithMostRecentDate compositeFieldsInfo = new MetadataWithMostRecentDate(MetadataColumnFamilyConstants.COLF_CI);
    private final MetadataWithMostRecentDate compositeSeparators = new MetadataWithMostRecentDate(MetadataColumnFamilyConstants.COLF_CISEP);
    private final MetadataWithMostRecentDate dataTypeFieldsInfo = new MetadataWithMostRecentDate(MetadataColumnFamilyConstants.COLF_T);
    private final MetadataWithMostRecentDate normalizedFieldsInfo = new MetadataWithMostRecentDate(MetadataColumnFamilyConstants.COLF_N);

    // stores field name, data type, and most recent event date
    private final MetadataWithMostRecentDate eventFieldsInfo = new MetadataWithMostRecentDate(MetadataColumnFamilyConstants.COLF_E);
    private final MetadataWithMostRecentDate termFrequencyFieldsInfo = new MetadataWithMostRecentDate(MetadataColumnFamilyConstants.COLF_TF);

    // stores counts
    private final MetadataCounterGroup frequencyCounts = new MetadataCounterGroup(MetadataColumnFamilyConstants.COLF_F); // by event date
    private final MetadataCounterGroup indexedFieldsLoadDateCounts;
    private final MetadataCounterGroup reverseIndexedFieldsLoadDateCounts;
    private final MetadataCounterGroup indexedCounts = new MetadataCounterGroup(MetadataColumnFamilyConstants.COLF_I);
    private final MetadataCounterGroup reverseIndexedCounts = new MetadataCounterGroup(MetadataColumnFamilyConstants.COLF_RI);

    private boolean writeFrequencyCounts = false;

    // the event and load days, formatted once per day rather than once per field and value
    private final DayFormatter eventDays = new DayFormatter();
    private final DayFormatter loadDays = new DayFormatter();

    /**
     * @param shardTableName
     *            used as part of column family within LOAD_DATES_TABLE_NAME.
     * @param metadataTableName
     *            table where the metadata entries will be placed
     * @param shardIndexTableName
     *            used as part of column family within LOAD_DATES_TABLE_NAME
     * @param shardReverseIndexTableName
     *            used as part of column family within LOAD_DATES_TABLE_NAME
     * @param loadDatesTableName
     *            the table name for the load dates
     * @param writeFrequencyCounts
     *            whether to add to the metadata table's counts for field name by event date
     */
    public EventMetadata(@SuppressWarnings("UnusedParameters") Text shardTableName, Text metadataTableName, Text loadDatesTableName, Text shardIndexTableName,
                    Text shardReverseIndexTableName, boolean writeFrequencyCounts) {
        this.metadataTableName = metadataTableName;
        this.loadDatesTableName = loadDatesTableName;
        this.writeFrequencyCounts = writeFrequencyCounts;

        this.indexedFieldsLoadDateCounts = new MetadataCounterGroup("FIELD_NAME", shardIndexTableName);
        this.reverseIndexedFieldsLoadDateCounts = new MetadataCounterGroup("FIELD_NAME", shardReverseIndexTableName);
    }

    @Override
    public void addEvent(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields, long loadTimeInMillis) {
        addEvent(helper, event, fields, this.writeFrequencyCounts, INCLUDE_LOAD_DATES, loadTimeInMillis);
    }

    @Override
    public void addEvent(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields) {
        addEvent(helper, event, fields, this.writeFrequencyCounts, INCLUDE_LOAD_DATES, System.currentTimeMillis());
    }

    @Override
    public void addEventWithoutLoadDates(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields) {
        addEvent(helper, event, fields, this.writeFrequencyCounts, EXCLUDE_LOAD_DATES, System.currentTimeMillis());
    }

    @Override
    public void addEvent(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields, boolean frequency) {
        addEvent(helper, event, fields, frequency, INCLUDE_LOAD_DATES, System.currentTimeMillis());
    }

    protected void addEvent(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields, boolean frequency,
                    boolean shouldIncludeLoadDates, long loadDateInMillis) {
        /***
         * TODO: move this into the ingest helpers and data handlers
         */
        long countDelta = getCountDelta(helper);

        String loadDateStr = shouldIncludeLoadDates ? loadDays.format(loadDateInMillis) : null;

        for (Map.Entry<String,Collection<NormalizedContentInterface>> entry : fields.asMap().entrySet()) {
            String fieldName = entry.getKey();
            long fieldDelta = countDelta * entry.getValue().size();
            addEventField(helper, event, fieldName, fieldDelta, frequency);

            // if the field is indexed, reverse-indexed, or normalized, we need to write a dataType entry
            // using either the assigned dataType or the default dataType
            boolean shouldWriteDataType = false;

            if (helper.isIndexedField(fieldName)) {
                shouldWriteDataType = true;
                updateForIndexedField(helper, event, fields, countDelta, loadDateStr, NO_TOKEN_DESIGNATOR, fieldName);
            }

            if (helper.isReverseIndexedField(fieldName)) {
                shouldWriteDataType = true;
                updateForReverseIndexedField(helper, event, fields, countDelta, loadDateStr, NO_TOKEN_DESIGNATOR, fieldName);
            }

            if (helper.isNormalizedField(fieldName)) {
                shouldWriteDataType = true;
                log.debug("{} is normalized", fieldName);
                updateMetadata(this.normalizedFieldsInfo, helper, event, fields, fieldName);
            }

            if (helper.isDataTypeField(fieldName) || shouldWriteDataType) {
                log.debug("{} has a data type", fieldName);
                // write a dataType entry
                // using either the assigned dataType or the default dataType
                update(helper.getDataTypes(fieldName), event, entry.getValue(), "", 0, null, this.dataTypeFieldsInfo, null);
            } else {
                log.debug("{} apparently has no data type", fieldName);
            }

            if (helper.isCompositeField(fieldName)) {
                Collection<String> componentFields = helper.getCompositeFieldDefinitions().get(fieldName);
                this.compositeFieldsInfo.createOrUpdate(fieldName, event.getDataType().outputName(), String.join(",", componentFields), event.getDate());
                this.compositeSeparators.createOrUpdate(fieldName, event.getDataType().outputName(), helper.getCompositeFieldSeparators().get(fieldName),
                                event.getDate());
            }
        }

        addTokenizedContent(helper, event, fields, countDelta, loadDateStr);
    }

    protected long getCountDelta(IngestHelperInterface helper) {
        return (helper.getDeleteMode()) ? -1L : 1L;
    }

    protected void addEventField(IngestHelperInterface helper, RawRecordContainer event, String fieldName, long countDelta, boolean frequency) {
        // if only indexing this field, then do not add to event and frequency maps
        if (helper.isIndexOnlyField(fieldName)) {
            log.debug("{} is indexonly, not adding to event", fieldName);
            return;
        }

        if (helper.isCompositeField(fieldName) && !helper.isOverloadedCompositeField(fieldName)) {
            log.debug("{} is a composite, not adding to event", fieldName);
            return;
        }

        if (helper.isShardExcluded(fieldName)) {
            log.debug("{} is an excluded field, not adding to event", fieldName);
            return;
        }

        log.debug("createOrUpdate for {}", fieldName);
        eventFieldsInfo.createOrUpdate(fieldName, event.getDataType().outputName(), MetadataWithMostRecentDate.IGNORED_NORMALIZER_CLASS, event.getDate());

        if (frequency) {
            addToFrequencyCounts(event, fieldName, countDelta);
        }
    }

    protected void addToFrequencyCounts(RawRecordContainer event, String fieldName, long countDelta) {
        String date = eventDays.format(event.getDate());
        frequencyCounts.addToCount(countDelta, event.getDataType().outputName(), fieldName, date);
    }

    protected void updateForIndexedField(@SuppressWarnings("UnusedParameters") IngestHelperInterface helper, RawRecordContainer event,
                    Multimap<String,NormalizedContentInterface> fields, long countDelta, String loadDate, String tokenDesignator, String fieldName) {
        update(event, fields.get(fieldName), tokenDesignator, countDelta, loadDate, indexedCounts, indexedFieldsLoadDateCounts);
    }

    private void updateForCompositeField(@SuppressWarnings("UnusedParameters") IngestHelperInterface helper, RawRecordContainer event,
                    Multimap<String,NormalizedContentInterface> fields, long countDelta, String loadDate, String tokenDesignator, String fieldName) {
        update(event, fields.get(fieldName), tokenDesignator, countDelta, loadDate, indexedCounts, indexedFieldsLoadDateCounts);
    }

    protected void updateForReverseIndexedField(@SuppressWarnings("UnusedParameters") IngestHelperInterface helper, RawRecordContainer event,
                    Multimap<String,NormalizedContentInterface> fields, long countDelta, String loadDate, String tokenDesignator, String fieldName) {
        update(event, fields.get(fieldName), tokenDesignator, countDelta, loadDate, reverseIndexedCounts, reverseIndexedFieldsLoadDateCounts);
    }

    protected void update(List<datawave.data.type.Type<?>> types, RawRecordContainer event, Collection<NormalizedContentInterface> norms,
                    String tokenDesignator, long countDelta, String loadDate, MetadataWithMostRecentDate mostRecentDatesByIdentifier,
                    MetadataCounterGroup counts) {
        String dataType = event.getDataType().outputName();
        long eventDate = event.getDate();
        forEachIndexedField(norms, tokenDesignator, (field, count) -> {
            for (datawave.data.type.Type<?> type : types) {
                mostRecentDatesByIdentifier.createOrUpdate(field, dataType, type.getClass().getName(), eventDate);
                if (null != loadDate) {
                    updateLoadDateCounters(counts, event, field, count * countDelta, loadDate);
                }
            }
        });
    }

    protected void update(String[] names, RawRecordContainer event, Collection<NormalizedContentInterface> norms,
                    @SuppressWarnings("UnusedParameters") String tokenDesignator, long countDelta, String loadDate,
                    MetadataWithMostRecentDate mostRecentDatesByIdentifier, MetadataCounterGroup counts) {
        Type dataType = event.getDataType();
        long eventDate = event.getDate();
        for (NormalizedContentInterface norm : norms) {
            int counter = 0;
            for (String name : names) {
                // mostRecentDatesByIdentifier.createOrUpdate(norm.getIndexedFieldName() + tokenDesignator, dataType.outputName(), name, eventDate);
                mostRecentDatesByIdentifier.createOrUpdate(name, dataType.outputName(), norm.getIndexedFieldName() + "," + counter++, eventDate);
                if (null != loadDate) {
                    // updateLoadDateCounters(counts, event, norm.getIndexedFieldName() + tokenDesignator, countDelta, loadDate);
                    updateLoadDateCounters(counts, event, name, countDelta, loadDate);
                }
            }
        }
    }

    protected void update(RawRecordContainer event, Collection<NormalizedContentInterface> norms, String tokenDesignator, long countDelta, String loadDate,
                    MetadataWithMostRecentDate mostRecentDatesByIdentifier, MetadataCounterGroup counts) {
        String dataType = event.getDataType().outputName();
        long eventDate = event.getDate();
        forEachIndexedField(norms, tokenDesignator, (field, count) -> {
            mostRecentDatesByIdentifier.createOrUpdate(field, dataType, null, eventDate);
            if (null != loadDate) {
                updateLoadDateCounters(counts, event, field, count * countDelta, loadDate);
            }
        });
    }

    protected void update(RawRecordContainer event, Collection<NormalizedContentInterface> norms, String tokenDesignator, long countDelta, String loadDate,
                    MetadataWithEventDate metadata, MetadataCounterGroup counts) {
        for (NormalizedContentInterface norm : norms) {
            String field = norm.getIndexedFieldName() + tokenDesignator;
            metadata.put(field, event.getDataType().outputName(), event.getDate());
            if (null != loadDate) {
                updateLoadDateCounters(counts, event, field, countDelta, loadDate);
            }
        }
    }

    protected void update(RawRecordContainer event, Collection<NormalizedContentInterface> norms, String tokenDesignator, long countDelta, String loadDate,
                    MetadataCounterGroup metadata, MetadataCounterGroup counts) {
        String dataType = event.getDataType().outputName();
        String eventDay = eventDays.format(event.getDate());
        forEachIndexedField(norms, tokenDesignator, (field, count) -> {
            metadata.addToCount(count * countDelta, dataType, field, eventDay);
            if (null != loadDate) {
                updateLoadDateCounters(counts, event, field, count * countDelta, loadDate);
            }
        });
    }

    /**
     * Pass each indexed field name, plus the token designator, to the action with the number of values that carry it. Consecutive values with the same name are
     * passed as one, so a field whose values all have the same name, which is what {@code BaseIngestHelper} produces, makes one call. A name that comes back
     * after another one is passed again.
     */
    private static void forEachIndexedField(Collection<NormalizedContentInterface> norms, String tokenDesignator, ObjLongConsumer<String> action) {
        String name = null;
        long count = 0;
        for (NormalizedContentInterface norm : norms) {
            String next = norm.getIndexedFieldName();
            if (count > 0 && !Objects.equals(next, name)) {
                action.accept(withDesignator(name, tokenDesignator), count);
                count = 0;
            }
            name = next;
            count++;
        }
        if (count > 0) {
            action.accept(withDesignator(name, tokenDesignator), count);
        }
    }

    /**
     * The name plus the token designator, without building a new string when there is no designator. A null name becomes "null", as concatenation makes it.
     */
    private static String withDesignator(String indexedFieldName, String tokenDesignator) {
        return NO_TOKEN_DESIGNATOR.equals(tokenDesignator) ? String.valueOf(indexedFieldName) : indexedFieldName + tokenDesignator;
    }

    protected void updateMetadata(MetadataWithMostRecentDate metadataInfo, @SuppressWarnings("UnusedParameters") IngestHelperInterface helper,
                    RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields, String fieldName) {
        // will ignore the update load counters because it's null
        update(event, fields.get(fieldName), "", 0, null, metadataInfo, null);
    }

    protected void addTokenizedContent(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields,
                    long countDelta, String loadDate) {
        if (helper instanceof TermFrequencyIngestHelperInterface) {
            TermFrequencyIngestHelperInterface h = (TermFrequencyIngestHelperInterface) helper;
            for (String field : fields.keySet()) {
                if (h.isTermFrequencyField(field)) {
                    termFrequencyFieldsInfo.createOrUpdate(field, event.getDataType().outputName(), MetadataWithMostRecentDate.IGNORED_NORMALIZER_CLASS,
                                    event.getDate());
                }
            }
        }

        // The ContentIndexingColumnBasedHandler uses helpers with this interface
        if (helper instanceof AbstractContentIngestHelper) {
            String tokenDesignator = Objects.toString(((AbstractContentIngestHelper) helper).getTokenFieldNameDesignator(), "");
            AbstractContentIngestHelper h = (AbstractContentIngestHelper) helper;
            for (String field : fields.keySet()) {
                boolean contentIndexField = h.isContentIndexField(field);
                boolean indexListField = h.isIndexListField(field);
                String fieldTokenDesignator = contentIndexField ? tokenDesignator : "";
                if (contentIndexField || indexListField) {
                    updateForIndexedField(helper, event, fields, countDelta, loadDate, fieldTokenDesignator, field);
                    termFrequencyFieldsInfo.createOrUpdate(withDesignator(field, fieldTokenDesignator), event.getDataType().outputName(),
                                    MetadataWithMostRecentDate.IGNORED_NORMALIZER_CLASS, event.getDate());
                }

                if (h.isReverseContentIndexField(field) || h.isReverseIndexListField(field)) {
                    updateForReverseIndexedField(helper, event, fields, countDelta, loadDate, fieldTokenDesignator, field);
                }

                // Update the T record for tokens in addition to the base fields.
                if (contentIndexField) {
                    update(helper.getDataTypes(field), event, fields.get(field), fieldTokenDesignator, 0, null, this.dataTypeFieldsInfo, null);
                }

                // Add T record indexed list field, as well as its token. Tokenized fields are always text and are not normalized in the handler
                if (indexListField) {
                    log.debug("{} as a data type", field);
                    // write a dataType entry
                    // using either the assigned dataType or the default dataType
                    update(helper.getDataTypes(field), event, fields.get(field), "", 0, null, this.dataTypeFieldsInfo, null);
                }
            }
        }

        if (helper instanceof IndexOnlyIngestHelperInterface) {
            Set<String> indexOnlyFields = ((IndexOnlyIngestHelperInterface) helper).getIndexOnlyFields();
            for (String fieldName : indexOnlyFields) {
                if (fields.containsKey(fieldName)) {
                    updateForIndexedField(helper, event, fields, countDelta, loadDate, "", fieldName);
                }
            }
        }

        if (helper instanceof CompositeIngestHelperInterface) {
            Set<String> compositeFields = ((CompositeIngestHelperInterface) helper).getCompositeFields();
            for (String fieldName : compositeFields) {
                if (fields.containsKey(fieldName)) {
                    updateForCompositeField(helper, event, fields, countDelta, loadDate, "", fieldName);
                }
            }
        }
    }

    /**
     * Add to a field's load date count. This is called once for each run of consecutive values with the same indexed field name, so an override must use
     * {@code countDelta} rather than count its calls.
     *
     * @param countGroup
     *            the counts to add to
     * @param event
     *            the event
     * @param fieldName
     *            the indexed field name, including any token designator
     * @param countDelta
     *            the amount to add: the number of values, negative when deleting
     * @param loadDate
     *            the load date as yyyyMMdd, or null to add nothing
     */
    protected void updateLoadDateCounters(MetadataCounterGroup countGroup, RawRecordContainer event, String fieldName, long countDelta, String loadDate) {
        if (null != loadDate) {
            countGroup.addToCount(countDelta, event.getDataType().outputName(), fieldName, loadDate);
        }
    }

    @Override
    public Multimap<BulkIngestKey,Value> getBulkMetadata() {
        Multimap<BulkIngestKey,Value> bulkData = HashMultimap.create();

        addIndexedFieldToMetadata(bulkData, eventFieldsInfo);
        addIndexedFieldToMetadata(bulkData, termFrequencyFieldsInfo);

        addCountsToMetadata(bulkData, indexedCounts);
        addCountsToMetadata(bulkData, reverseIndexedCounts);
        addCountsToMetadata(bulkData, frequencyCounts);

        addIndexedFieldToMetadata(bulkData, dataTypeFieldsInfo);
        addIndexedFieldToMetadata(bulkData, normalizedFieldsInfo);

        addIndexedFieldToMetadata(bulkData, this.compositeFieldsInfo);
        addIndexedFieldToMetadata(bulkData, this.compositeSeparators);

        addToLoadDates(bulkData, this.indexedFieldsLoadDateCounts);
        addToLoadDates(bulkData, this.reverseIndexedFieldsLoadDateCounts);

        return bulkData;
    }

    protected void addToLoadDates(Multimap<BulkIngestKey,Value> results, MetadataCounterGroup countsGroup) {
        if (loadDatesTableName != null) {
            for (MetadataCounterGroup.Components entry : countsGroup.getEntries()) {
                Long count = entry.getCount();
                Key k = new Key(new Text(entry.getRowId()), countsGroup.getColumnFamily(), new Text(entry.getDate() + DELIMITER + entry.getDataType()));

                addToResults(results, count, k, loadDatesTableName);
            }
        }
    }

    protected void addCountsToMetadata(Multimap<BulkIngestKey,Value> results, MetadataCounterGroup frequencies) {
        // Do not write the counts if these are for "f" rows and writeFrequencyCounts is false.
        if (!frequencies.getColumnFamily().equals(MetadataColumnFamilyConstants.COLF_F) || writeFrequencyCounts) {
            for (MetadataCounterGroup.Components entry : frequencies.getEntries()) {
                Long count = entry.getCount();
                String date = entry.getDate();
                Key key = new Key(new Text(entry.getRowId()), frequencies.getColumnFamily(),
                                new Text(entry.getDataType() + DELIMITER + FrequencyMetadataAggregator.AGGREGATED),
                                DateHelper.parse(entry.getDate()).getTime());
                addToResults(results, date, count, key, this.metadataTableName);
            }
        }
    }

    protected void addToResults(Multimap<BulkIngestKey,Value> results, Long value, Key key, Text tableName) {
        BulkIngestKey bk = new BulkIngestKey(tableName, key);
        results.put(bk, new Value(SummingCombiner.VAR_LEN_ENCODER.encode(value)));
    }

    protected void addToResults(Multimap<BulkIngestKey,Value> results, String date, Long value, Key key, Text tableName) {
        BulkIngestKey bk = new BulkIngestKey(tableName, key);
        DateFrequencyMap map = new DateFrequencyMap();
        map.put(date, value);
        results.put(bk, new Value(map.toBytes()));
    }

    protected void addIndexedFieldToMetadata(Multimap<BulkIngestKey,Value> results, MetadataWithMostRecentDate mostRecentDates) {
        for (MetadataWithMostRecentDate.Components entry : mostRecentDates.entries()) {
            long mostRecentDate = entry.getMostRecentDate();
            Text fieldName = new Text(entry.getFieldName());
            Text colq = new Text(entry.getDataType());
            if (null != entry.getNormalizerClassName()) {
                TextUtil.textAppend(colq, entry.getNormalizerClassName());
            }
            Key k = new Key(fieldName, mostRecentDates.getColumnFamily(), colq, mostRecentDate);
            BulkIngestKey bk = new BulkIngestKey(metadataTableName, k);
            results.put(bk, DataTypeHandler.NULL_VALUE);
        }
    }

    @Override
    public void clear() {
        this.eventFieldsInfo.clear();
        this.termFrequencyFieldsInfo.clear();
        this.frequencyCounts.clear();

        this.indexedCounts.clear();
        this.reverseIndexedCounts.clear();

        this.reverseIndexedFieldsLoadDateCounts.clear();
    }

    /**
     * Formats epoch millis as {@link DateHelper#format(long)} does (yyyyMMdd in UTC), reusing the last result while the day stays the same. A UTC day is
     * exactly 86,400,000 ms, so the day number decides the formatted string.
     */
    private static final class DayFormatter {
        private static final long MILLIS_PER_DAY = 86_400_000L;
        private long day;
        private String formatted;

        String format(long millis) {
            long d = Math.floorDiv(millis, MILLIS_PER_DAY);
            if (formatted == null || d != day) {
                formatted = DateHelper.format(millis);
                day = d;
            }
            return formatted;
        }
    }
}
