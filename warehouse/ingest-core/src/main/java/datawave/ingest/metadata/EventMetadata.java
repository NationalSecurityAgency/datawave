package datawave.ingest.metadata;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.user.SummingCombiner;
import org.apache.hadoop.io.Text;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;

import datawave.ingest.data.RawRecordContainer;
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
 */
public class EventMetadata implements RawRecordMetadata {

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

    /**
     * Add one event's fields to the metadata. Each field is visited once, and the helper is asked each of its questions about the field once; the indexed and
     * token counts that the content, index-only and composite helper interfaces add are folded into the same visit.
     * <p>
     * A field's values are walked once. When they all carry the field's own name as their indexed name, which is what {@code BaseIngestHelper} produces, every
     * count is one update of the number of values times the delta and every most-recent-date entry is one update. Otherwise each run of consecutive values with
     * the same indexed name makes one update.
     * <p>
     * A field that more than one of those paths covers is still counted once per path, as before: a content-indexed field with no token designator, for
     * example, adds its values to the indexed and load date counts twice.
     *
     * @param helper
     *            the ingest helper for the event's data type
     * @param event
     *            the event
     * @param fields
     *            the event's normalized fields, keyed by indexed field name
     * @param frequency
     *            whether to add to the field frequency counts
     * @param shouldIncludeLoadDates
     *            whether to add to the load date counts
     * @param loadDateInMillis
     *            the load date
     */
    protected void addEvent(IngestHelperInterface helper, RawRecordContainer event, Multimap<String,NormalizedContentInterface> fields, boolean frequency,
                    boolean shouldIncludeLoadDates, long loadDateInMillis) {
        final long countDelta = getCountDelta(helper);
        final String loadDate = shouldIncludeLoadDates ? loadDays.format(loadDateInMillis) : null;
        final String dataType = event.getDataType().outputName();
        final long eventDate = event.getDate();
        final String eventDay = eventDays.format(eventDate);

        // the optional helper interfaces, resolved once per event instead of once per field
        final TermFrequencyIngestHelperInterface termFrequencyHelper = helper instanceof TermFrequencyIngestHelperInterface
                        ? (TermFrequencyIngestHelperInterface) helper
                        : null;
        final AbstractContentIngestHelper contentHelper = helper instanceof AbstractContentIngestHelper ? (AbstractContentIngestHelper) helper : null;
        final String tokenDesignator = contentHelper == null ? NO_TOKEN_DESIGNATOR : Objects.toString(contentHelper.getTokenFieldNameDesignator(), "");
        final Set<String> indexOnlyFields = helper instanceof IndexOnlyIngestHelperInterface ? ((IndexOnlyIngestHelperInterface) helper).getIndexOnlyFields()
                        : null;
        final Set<String> compositeFields = helper instanceof CompositeIngestHelperInterface ? ((CompositeIngestHelperInterface) helper).getCompositeFields()
                        : null;

        for (Map.Entry<String,Collection<NormalizedContentInterface>> entry : fields.asMap().entrySet()) {
            final String fieldName = entry.getKey();
            final FieldValues values = new FieldValues(fieldName, entry.getValue());
            final boolean composite = helper.isCompositeField(fieldName);

            // the 'e' and 'f' entries are only for fields stored in the event: not index only, not a non-overloaded composite, not excluded from the shard
            if (!helper.isIndexOnlyField(fieldName) && !(composite && !helper.isOverloadedCompositeField(fieldName)) && !helper.isShardExcluded(fieldName)) {
                eventFieldsInfo.createOrUpdate(fieldName, dataType, MetadataWithMostRecentDate.IGNORED_NORMALIZER_CLASS, eventDate);
                if (frequency) {
                    frequencyCounts.addToCount(countDelta * values.count, dataType, fieldName, eventDay);
                }
            }

            // if the field is indexed, reverse-indexed, or normalized, we need to write a dataType entry
            // using either the assigned dataType or the default dataType
            boolean writeDataType = false;
            if (helper.isIndexedField(fieldName)) {
                writeDataType = true;
                addToCounts(values, NO_TOKEN_DESIGNATOR, countDelta, dataType, eventDay, loadDate, indexedCounts, indexedFieldsLoadDateCounts);
            }
            if (helper.isReverseIndexedField(fieldName)) {
                writeDataType = true;
                addToCounts(values, NO_TOKEN_DESIGNATOR, countDelta, dataType, eventDay, loadDate, reverseIndexedCounts, reverseIndexedFieldsLoadDateCounts);
            }
            if (helper.isNormalizedField(fieldName)) {
                writeDataType = true;
                updateMostRecentDates(values, NO_TOKEN_DESIGNATOR, dataType, eventDate, normalizedFieldsInfo);
            }

            List<datawave.data.type.Type<?>> types = null;
            boolean plainTypesWritten = false;
            if (writeDataType || helper.isDataTypeField(fieldName)) {
                types = helper.getDataTypes(fieldName);
                updateDataTypes(types, values, NO_TOKEN_DESIGNATOR, dataType, eventDate);
                plainTypesWritten = true;
            }

            if (composite) {
                Collection<String> componentFields = helper.getCompositeFieldDefinitions().get(fieldName);
                this.compositeFieldsInfo.createOrUpdate(fieldName, dataType, String.join(",", componentFields), eventDate);
                this.compositeSeparators.createOrUpdate(fieldName, dataType, helper.getCompositeFieldSeparators().get(fieldName), eventDate);
            }

            if (termFrequencyHelper != null && termFrequencyHelper.isTermFrequencyField(fieldName)) {
                termFrequencyFieldsInfo.createOrUpdate(fieldName, dataType, MetadataWithMostRecentDate.IGNORED_NORMALIZER_CLASS, eventDate);
            }

            // The ContentIndexingColumnBasedHandler uses helpers with this interface
            if (contentHelper != null) {
                final boolean contentIndex = contentHelper.isContentIndexField(fieldName);
                final boolean indexList = contentHelper.isIndexListField(fieldName);
                final String fieldTokenDesignator = contentIndex ? tokenDesignator : NO_TOKEN_DESIGNATOR;
                if (contentIndex || indexList) {
                    addToCounts(values, fieldTokenDesignator, countDelta, dataType, eventDay, loadDate, indexedCounts, indexedFieldsLoadDateCounts);
                    termFrequencyFieldsInfo.createOrUpdate(fieldTokenDesignator.isEmpty() ? fieldName : fieldName + fieldTokenDesignator, dataType,
                                    MetadataWithMostRecentDate.IGNORED_NORMALIZER_CLASS, eventDate);
                }
                if (contentHelper.isReverseContentIndexField(fieldName) || contentHelper.isReverseIndexListField(fieldName)) {
                    addToCounts(values, fieldTokenDesignator, countDelta, dataType, eventDay, loadDate, reverseIndexedCounts,
                                    reverseIndexedFieldsLoadDateCounts);
                }
                // Update the T record for tokens in addition to the base fields. Repeating an update already made for this event changes nothing, so the
                // updates without a token designator are skipped when the field's types were written above.
                if (contentIndex && !(fieldTokenDesignator.isEmpty() && plainTypesWritten)) {
                    if (types == null) {
                        types = helper.getDataTypes(fieldName);
                    }
                    updateDataTypes(types, values, fieldTokenDesignator, dataType, eventDate);
                    plainTypesWritten |= fieldTokenDesignator.isEmpty();
                }
                // Add T record indexed list field, as well as its token. Tokenized fields are always text and are not normalized in the handler
                if (indexList && !plainTypesWritten) {
                    if (types == null) {
                        types = helper.getDataTypes(fieldName);
                    }
                    updateDataTypes(types, values, NO_TOKEN_DESIGNATOR, dataType, eventDate);
                }
            }

            if (indexOnlyFields != null && indexOnlyFields.contains(fieldName)) {
                addToCounts(values, NO_TOKEN_DESIGNATOR, countDelta, dataType, eventDay, loadDate, indexedCounts, indexedFieldsLoadDateCounts);
            }
            if (compositeFields != null && compositeFields.contains(fieldName)) {
                addToCounts(values, NO_TOKEN_DESIGNATOR, countDelta, dataType, eventDay, loadDate, indexedCounts, indexedFieldsLoadDateCounts);
            }
        }
    }

    protected long getCountDelta(IngestHelperInterface helper) {
        return (helper.getDeleteMode()) ? -1L : 1L;
    }

    /**
     * Add to the counts of the values' indexed names, plus the token designator, by event day, and to their load date counts when there is a load date.
     */
    private static void addToCounts(FieldValues values, String tokenDesignator, long countDelta, String dataType, String eventDay, String loadDate,
                    MetadataCounterGroup counts, MetadataCounterGroup loadDateCounts) {
        if (values.uniformName != null) {
            addToCount(name(values.uniformName, tokenDesignator), values.count * countDelta, dataType, eventDay, loadDate, counts, loadDateCounts);
            return;
        }
        String runName = null;
        long runLength = 0;
        for (NormalizedContentInterface norm : values.norms) {
            String indexedFieldName = norm.getIndexedFieldName();
            if (runLength > 0 && Objects.equals(indexedFieldName, runName)) {
                runLength++;
                continue;
            }
            if (runLength > 0) {
                addToCount(name(runName, tokenDesignator), runLength * countDelta, dataType, eventDay, loadDate, counts, loadDateCounts);
            }
            runName = indexedFieldName;
            runLength = 1;
        }
        if (runLength > 0) {
            addToCount(name(runName, tokenDesignator), runLength * countDelta, dataType, eventDay, loadDate, counts, loadDateCounts);
        }
    }

    private static void addToCount(String field, long delta, String dataType, String eventDay, String loadDate, MetadataCounterGroup counts,
                    MetadataCounterGroup loadDateCounts) {
        counts.addToCount(delta, dataType, field, eventDay);
        if (null != loadDate) {
            loadDateCounts.addToCount(delta, dataType, field, loadDate);
        }
    }

    /**
     * Update the most recent date of the values' indexed names, plus the token designator, with no normalizer.
     */
    private static void updateMostRecentDates(FieldValues values, String tokenDesignator, String dataType, long eventDate,
                    MetadataWithMostRecentDate mostRecentDates) {
        if (values.uniformName != null) {
            mostRecentDates.createOrUpdate(name(values.uniformName, tokenDesignator), dataType, null, eventDate);
            return;
        }
        boolean first = true;
        String previous = null;
        for (NormalizedContentInterface norm : values.norms) {
            String indexedFieldName = norm.getIndexedFieldName();
            if (first || !Objects.equals(indexedFieldName, previous)) {
                mostRecentDates.createOrUpdate(name(indexedFieldName, tokenDesignator), dataType, null, eventDate);
                previous = indexedFieldName;
                first = false;
            }
        }
    }

    /**
     * Write the 'T' entries: the most recent date of the values' indexed names, plus the token designator, for each of the types.
     */
    private void updateDataTypes(List<datawave.data.type.Type<?>> types, FieldValues values, String tokenDesignator, String dataType, long eventDate) {
        if (types.isEmpty()) {
            return;
        }
        if (values.uniformName != null) {
            String field = name(values.uniformName, tokenDesignator);
            for (datawave.data.type.Type<?> type : types) {
                dataTypeFieldsInfo.createOrUpdate(field, dataType, type.getClass().getName(), eventDate);
            }
            return;
        }
        boolean first = true;
        String previous = null;
        for (NormalizedContentInterface norm : values.norms) {
            String indexedFieldName = norm.getIndexedFieldName();
            if (first || !Objects.equals(indexedFieldName, previous)) {
                String field = name(indexedFieldName, tokenDesignator);
                for (datawave.data.type.Type<?> type : types) {
                    dataTypeFieldsInfo.createOrUpdate(field, dataType, type.getClass().getName(), eventDate);
                }
                previous = indexedFieldName;
                first = false;
            }
        }
    }

    /**
     * The indexed field name plus the token designator, without building a new string when there is no designator. A null name becomes "null", as it did when
     * the two were always concatenated.
     */
    private static String name(String indexedFieldName, String tokenDesignator) {
        return tokenDesignator.isEmpty() ? String.valueOf(indexedFieldName) : indexedFieldName + tokenDesignator;
    }

    /**
     * One field's values, walked once: how many there are, and the field name when every value carries it as its indexed name.
     */
    private static final class FieldValues {
        final Collection<NormalizedContentInterface> norms;
        final int count;
        /** the field name if every value's indexed name equals it, otherwise null */
        final String uniformName;

        FieldValues(String fieldName, Collection<NormalizedContentInterface> norms) {
            int n = 0;
            boolean uniform = fieldName != null;
            for (NormalizedContentInterface norm : norms) {
                if (uniform) {
                    String indexedFieldName = norm.getIndexedFieldName();
                    uniform = indexedFieldName == fieldName || fieldName.equals(indexedFieldName);
                }
                n++;
            }
            this.norms = norms;
            this.count = n;
            this.uniformName = uniform ? fieldName : null;
        }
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
}
