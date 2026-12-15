package datawave.query.iterator;

import static datawave.query.iterator.QueryOptions.ALLOW_FIELD_INDEX_EVALUATION;
import static datawave.query.iterator.QueryOptions.ALLOW_TERM_FREQUENCY_LOOKUP;
import static datawave.query.iterator.QueryOptions.CONTAINS_INDEX_ONLY_TERMS;
import static datawave.query.iterator.QueryOptions.END_TIME;
import static datawave.query.iterator.QueryOptions.HDFS_SITE_CONFIG_URLS;
import static datawave.query.iterator.QueryOptions.HIT_LIST;
import static datawave.query.iterator.QueryOptions.INCLUDE_GROUPING_CONTEXT;
import static datawave.query.iterator.QueryOptions.INDEXED_FIELDS;
import static datawave.query.iterator.QueryOptions.INDEX_ONLY_FIELDS;
import static datawave.query.iterator.QueryOptions.IVARATOR_CACHE_DIR_CONFIG;
import static datawave.query.iterator.QueryOptions.NON_INDEXED_DATATYPES;
import static datawave.query.iterator.QueryOptions.QUERY;
import static datawave.query.iterator.QueryOptions.QUERY_ID;
import static datawave.query.iterator.QueryOptions.SCAN_ID;
import static datawave.query.iterator.QueryOptions.SERIAL_EVALUATION_PIPELINE;
import static datawave.query.iterator.QueryOptions.SORTED_UIDS;
import static datawave.query.iterator.QueryOptions.START_TIME;
import static datawave.query.iterator.QueryOptions.TERM_FREQUENCIES_REQUIRED;
import static datawave.query.iterator.QueryOptions.TERM_FREQUENCY_FIELDS;
import static datawave.query.iterator.QueryOptions.UNIQUE_FIELDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import static org.mockito.Mockito.ignoreStubs;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.io.IOException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import org.apache.accumulo.core.client.PluginEnvironment;
import org.apache.accumulo.core.conf.DefaultConfiguration;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.PartialKey;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.util.ConfigurationImpl;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.google.common.base.Joiner;
import com.google.common.base.Preconditions;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.Multimap;

import datawave.data.hash.UID;
import datawave.data.type.LcNoDiacriticsType;
import datawave.data.type.Type;
import datawave.ingest.protobuf.TermWeight;
import datawave.ingest.protobuf.TermWeightPosition;
import datawave.query.Constants;
import datawave.query.QueryParameters;
import datawave.query.attributes.Attribute;
import datawave.query.attributes.Attributes;
import datawave.query.attributes.Document;
import datawave.query.function.JexlEvaluation;
import datawave.query.iterator.ivarator.IvaratorCacheDirConfig;
import datawave.query.predicate.EventDataQueryFilter;
import datawave.query.util.TypeMetadata;

/**
 * Integration tests for the QueryIterator
 *
 */
public class QueryIteratorIT {

    @TempDir
    public Path temporaryFolder;

    protected TestLookupTask lookupTask;
    protected SortedListKeyValueIterator baseIterator;
    protected Map<String,String> options;
    protected IteratorEnvironment iterEnv;
    protected PluginEnvironment pluginEnv;
    protected EventDataQueryFilter filter;
    protected TypeMetadata typeMetadata;

    // Default row is for day 20190314, shard 0
    protected static final String DEFAULT_ROW = "20190314_0";

    // Default if test does not specify a datatype
    protected static final String DEFAULT_DATATYPE = "dataType1";

    // Default uid if no uid was specified
    protected static final String DEFAULT_UID = "123.345.567";

    // Event time
    protected long eventTimestamp = 11;

    public Path tempPath;

    protected Set<String> indexedFields = Set.of("EVENT_FIELD1", "EVENT_FIELD4", "EVENT_FIELD6", "TF_FIELD0", "TF_FIELD1", "TF_FIELD2", "INDEX_ONLY_FIELD1",
                    "INDEX_ONLY_FIELD2", "INDEX_ONLY_FIELD3");
    protected Set<String> indexOnlyFields = Set.of("TF_FIELD0", "TF_FIELD1", "TF_FIELD2", "INDEX_ONLY_FIELD1", "INDEX_ONLY_FIELD2", "INDEX_ONLY_FIELD3");
    protected Set<String> termFrequencyFields = Set.of("TF_FIELD0", "TF_FIELD1", "TF_FIELD2");

    protected static final Value EMPTY_VALUE = new Value();

    protected Class getIteratorClass() {
        return QueryIterator.class;
    }

    @BeforeEach
    public void setup() throws IOException {
        lookupTask = new TestLookupTask(getIteratorClass());
        options = new HashMap<>();
        tempPath = Files.createTempDirectory(temporaryFolder, "query-");

        // global options

        // force serial pipelines
        options.put(SERIAL_EVALUATION_PIPELINE, "true");
        options.put(ALLOW_FIELD_INDEX_EVALUATION, "true");
        options.put(ALLOW_TERM_FREQUENCY_LOOKUP, "true");

        // set the indexed fields list
        options.put(INDEXED_FIELDS, Joiner.on(',').join(indexedFields));
        options.put(INDEX_ONLY_FIELDS, Joiner.on(',').join(indexOnlyFields));
        options.put(TERM_FREQUENCY_FIELDS, Joiner.on(',').join(termFrequencyFields));

        // set the unindexed fields list
        Multimap<String,Type<?>> nonIndexedQueryFieldsDatatypes = HashMultimap.create();
        nonIndexedQueryFieldsDatatypes.put("EVENT_FIELD2", new LcNoDiacriticsType());
        nonIndexedQueryFieldsDatatypes.put("EVENT_FIELD3", new LcNoDiacriticsType());
        nonIndexedQueryFieldsDatatypes.put("EVENT_FIELD5", new LcNoDiacriticsType());
        String nonIndexedTypes = QueryOptions.buildFieldNormalizerString(nonIndexedQueryFieldsDatatypes);
        options.put(NON_INDEXED_DATATYPES, nonIndexedTypes);

        // set a query id
        options.put(QUERY_ID, UUID.randomUUID().toString());

        // set a scanId
        options.put(SCAN_ID, UUID.randomUUID().toString());

        // setup ivarator settings
        IvaratorCacheDirConfig config = new IvaratorCacheDirConfig("file://" + tempPath.toAbsolutePath());
        options.put(IVARATOR_CACHE_DIR_CONFIG, IvaratorCacheDirConfig.toJson(config));
        URL hdfsSiteConfig = this.getClass().getResource("/testhadoop.config");
        Preconditions.checkNotNull(hdfsSiteConfig);
        options.put(HDFS_SITE_CONFIG_URLS, hdfsSiteConfig.toExternalForm());

        // query time range
        options.put(START_TIME, "10");
        options.put(END_TIME, "100");

        // these will be marked as indexed fields
        typeMetadata = new TypeMetadata();
        typeMetadata.put("EVENT_FIELD1", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");
        typeMetadata.put("EVENT_FIELD4", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");
        typeMetadata.put("EVENT_FIELD6", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");
        typeMetadata.put("TF_FIELD0", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");
        typeMetadata.put("TF_FIELD1", DEFAULT_DATATYPE, CommaFreeType.class.getName());
        typeMetadata.put("TF_FIELD2", DEFAULT_DATATYPE, CommaFreeType.class.getName());
        typeMetadata.put("INDEX_ONLY_FIELD1", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");
        typeMetadata.put("INDEX_ONLY_FIELD2", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");
        typeMetadata.put("INDEX_ONLY_FIELD3", DEFAULT_DATATYPE, "datawave.data.type.LcNoDiacriticsType");

        iterEnv = mock(IteratorEnvironment.class);
        pluginEnv = mock(PluginEnvironment.class);
        lenient().doReturn(DefaultConfiguration.getInstance()).when(iterEnv).getConfig();
        lenient().doReturn(pluginEnv).when(iterEnv).getPluginEnv();
        lenient().doReturn(new ConfigurationImpl(DefaultConfiguration.getInstance())).when(pluginEnv).getConfiguration();
        filter = mock(EventDataQueryFilter.class);
    }

    @AfterEach
    public void cleanUp() {
        tempPath.toFile().deleteOnExit();
    }

    protected List<Map.Entry<Key,Value>> addIndexedField(String row, String dataType, String uid, String field, String value, long eventTimestamp) {
        List<Map.Entry<Key,Value>> listSource = new ArrayList<>();

        listSource.add(Map.entry(getEvent(row, field, value, dataType, uid, eventTimestamp), EMPTY_VALUE));
        String cleanFieldForFi = field;
        int baseFieldIndex = field.indexOf(".");
        if (baseFieldIndex > -1) {
            cleanFieldForFi = cleanFieldForFi.substring(0, baseFieldIndex);
        }
        listSource.add(Map.entry(getFI(row, cleanFieldForFi, value, dataType, uid, eventTimestamp), EMPTY_VALUE));

        return listSource;
    }

    protected List<Map.Entry<Key,Value>> addEvent(String uid) {
        return addEvent(DEFAULT_ROW, DEFAULT_DATATYPE, uid, eventTimestamp);
    }

    protected List<Map.Entry<Key,Value>> addEvent(String uid, long eventTimestamp) {
        return addEvent(DEFAULT_ROW, DEFAULT_DATATYPE, uid, eventTimestamp);
    }

    protected List<Map.Entry<Key,Value>> addEvent(String row, String dataType, String uid, long eventTimestamp) {
        List<Map.Entry<Key,Value>> listSource = new ArrayList<>();

        // indexed
        listSource.addAll(addIndexedField(row, dataType, uid, "EVENT_FIELD1", "a", eventTimestamp));
        // unindexed
        listSource.add(Map.entry(getEvent(row, "EVENT_FIELD2", "b", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getEvent(row, "EVENT_FIELD3", "c", dataType, uid, eventTimestamp), EMPTY_VALUE));
        // indexed
        listSource.addAll(addIndexedField(row, dataType, uid, "EVENT_FIELD4", "d", eventTimestamp));

        // unindexed
        listSource.add(Map.entry(getEvent(row, "EVENT_FIELD5", "e", dataType, uid, eventTimestamp), EMPTY_VALUE));
        // indexed
        listSource.addAll(addIndexedField(row, dataType, uid, "EVENT_FIELD6", "f", eventTimestamp));

        // add some indexed TF fields
        listSource.add(Map.entry(getEvent(DEFAULT_ROW, "TF_FIELD1", "a,, b,,, c,,", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD1", "a b c", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD1", "a", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD1", "b", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD1", "c", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getTF(row, "TF_FIELD1", "a", dataType, uid, eventTimestamp), getTFValue(0)));
        listSource.add(Map.entry(getTF(row, "TF_FIELD1", "b", dataType, uid, eventTimestamp), getTFValue(1)));
        listSource.add(Map.entry(getTF(row, "TF_FIELD1", "c", dataType, uid, eventTimestamp), getTFValue(2)));

        listSource.add(Map.entry(getEvent(row, "TF_FIELD2", ",x, ,y, ,z,", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD2", "x y z", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD2", "x", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD2", "y", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "TF_FIELD2", "z", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getTF(row, "TF_FIELD2", "x", dataType, uid, eventTimestamp), getTFValue(23)));
        listSource.add(Map.entry(getTF(row, "TF_FIELD2", "y", dataType, uid, eventTimestamp), getTFValue(24)));
        listSource.add(Map.entry(getTF(row, "TF_FIELD2", "z", dataType, uid, eventTimestamp), getTFValue(25)));

        // add an index only TF
        listSource.add(Map.entry(getFI(row, "TF_FIELD4", "d", dataType, uid, eventTimestamp), getTFValue(3)));
        listSource.add(Map.entry(getTF(row, "TF_FIELD4", "d", dataType, uid, eventTimestamp), getTFValue(3)));

        // add some index only field data
        listSource.add(Map.entry(getFI(row, "INDEX_ONLY_FIELD1", "apple", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "INDEX_ONLY_FIELD1", "pear", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "INDEX_ONLY_FIELD1", "orange", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "INDEX_ONLY_FIELD2", "beef", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "INDEX_ONLY_FIELD2", "chicken", dataType, uid, eventTimestamp), EMPTY_VALUE));
        listSource.add(Map.entry(getFI(row, "INDEX_ONLY_FIELD2", "pork", dataType, uid, eventTimestamp), EMPTY_VALUE));

        return listSource;
    }

    protected List<Map.Entry<Key,Value>> configureTestData(long eventTime) {
        return new ArrayList<>(addEvent("123.345.456", eventTime));
    }

    protected Range getDocumentRange(String uid) {
        return getDocumentRange(DEFAULT_ROW, DEFAULT_DATATYPE, uid);
    }

    protected Range getDocumentRange(String row, String dataType, String uid) {
        // Check for a shard range
        if (uid == null) {
            return getShardRange(row);
        }

        Key startKey = new Key(row, dataType + Constants.NULL + uid);
        Key endKey = new Key(row, dataType + Constants.NULL + uid + Constants.NULL);
        return new Range(startKey, true, endKey, false);
    }

    protected Range getShardRange() {
        return getShardRange(DEFAULT_ROW);
    }

    protected Range getShardRange(String row) {
        Key startKey = new Key(row);
        return new Range(startKey, true, startKey.followingKey(PartialKey.ROW), false);
    }

    @Test
    public void indexOnly_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_documentSpecific_intersection_noExtraSourceDeepCopies_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "INDEX_ONLY_FIELD1 == 'apple' && INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_shardRange_intersection_noExtraSourceDeepCopies_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "INDEX_ONLY_FIELD1 == 'apple' && INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_documentSpecific_union_noExtraSourceDeepCopies_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "INDEX_ONLY_FIELD1 == 'apple' || INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_shardRange_union_noExtraSourceDeepCopies_test() throws IOException {
        // build the seek range for a shard
        Range seekRange = getShardRange();
        String query = "INDEX_ONLY_FIELD1 == 'apple' || INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_documentSpecific_hitTerm_test() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_shardRange_hitTerm_test() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a shard
        Range seekRange = getShardRange();
        String query = "INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        indexOnly_test(seekRange, "INDEX_ONLY_FIELD1 == 'fork'", true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "INDEX_ONLY_FIELD1 == 'fork'";
        indexOnly_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "INDEX_ONLY_FIELD1 == 'apple'";
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void indexOnly_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "INDEX_ONLY_FIELD1 == 'apple'";
        Map.Entry<Key,Map<String,List<String>>> secondEvent = getBaseExpectedEvent("123.345.457");
        secondEvent.getValue().put("INDEX_ONLY_FIELD1", List.of("apple"));
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), List.of(secondEvent));
    }

    @Test
    public void indexOnly_trailingRegex_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'ap.*'))";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_trailingRegex_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'ap.*'))";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_trailingRegex_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'f.*'))";
        indexOnly_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_trailingRegex_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'f.*'))";
        indexOnly_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_trailingRegex_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'ap.*'))";
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void indexOnly_trailingRegex_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'ap.*'))";
        Map.Entry<Key,Map<String,List<String>>> secondEvent = getBaseExpectedEvent("123.345.457");
        secondEvent.getValue().put("INDEX_ONLY_FIELD1", List.of("apple"));
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), List.of(secondEvent));
    }

    /**
     * The wait window / yielding framework can handle a key with an infinite start range, however an ivarator should never be handed a range with an infinite
     * start range -- ever.
     *
     * @throws IOException
     *             if something goes wrong
     */
    @Disabled
    @Test
    public void indexOnly_trailingRegex_infiniteRange_secondEvent_test() throws IOException {
        // build an infinite range to make sure the wait window / yielding framework can handle it
        Range seekRange = new Range(null, true, (Key) null, true);
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ 'ap.*'))";
        Map.Entry<Key,Map<String,List<String>>> secondEvent = getBaseExpectedEvent("123.345.457");
        secondEvent.getValue().put("INDEX_ONLY_FIELD1", List.of("apple"));
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), List.of(secondEvent));
    }

    @Test
    public void indexOnly_leadingRegex_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ '.*le'))";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_leadingRegex_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ '.*le'))";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_leadingRegex_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ '.*k'))";
        indexOnly_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_leadingRegex_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ '.*k'))";
        indexOnly_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void indexOnly_leadingRegex_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ '.*le'))";
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void indexOnly_leadingRegex_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (INDEX_ONLY_FIELD1 =~ '.*le'))";
        Map.Entry<Key,Map<String,List<String>>> secondEvent = getBaseExpectedEvent("123.345.457");
        secondEvent.getValue().put("INDEX_ONLY_FIELD1", List.of("apple"));
        indexOnly_test(seekRange, query, false, addEvent("123.345.457"), List.of(secondEvent));
    }

    @Test
    public void event_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 == 'b'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 == 'b'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_documentSpecific_hitTerm_test() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 == 'b'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_shardRange_hitTerm_test() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 == 'b'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 == 'a'";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 == 'a'";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 == 'b'";
        event_test(seekRange, query, false, null, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void event_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 == 'b'";
        event_test(seekRange, query, false, null, addEvent("123.345.457"), Collections.singletonList(getBaseExpectedEvent("123.345.457")));
    }

    @Test
    public void event_trailingRegex_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 =~ 'b.*'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_trailingRegex_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 =~ 'b.*'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_trailingRegex_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 =~ 'a.*'";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_trailingRegex_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 =~ 'a.*'";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_trailingRegex_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 =~ 'b.*'";
        event_test(seekRange, query, false, null, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void event_trailingRegex_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 =~ 'b.*'";
        event_test(seekRange, query, false, null, addEvent("123.345.457"), Collections.singletonList(getBaseExpectedEvent("123.345.457")));
    }

    @Test
    public void event_leadingRegex_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 =~ '.*b'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_leadingRegex_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 =~ '.*b'";
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_leadingRegex_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 =~ '.*a'";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_leadingRegex_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 =~ '.*a'";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_leadingRegex_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD2 =~ '.*b'";
        event_test(seekRange, query, false, null, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void event_leadingRegex_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD2 =~ '.*b'";
        event_test(seekRange, query, false, null, addEvent("123.345.457"), Collections.singletonList(getBaseExpectedEvent("123.345.457")));
    }

    @Test
    public void event_bogusIvaratorCacheDir_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*d'))";

        // setup a bogus ivarator cache dir for the config
        options.put(IVARATOR_CACHE_DIR_CONFIG, IvaratorCacheDirConfig.toJson(new IvaratorCacheDirConfig("hddfs://bogusPath")));

        assertThrows(IOException.class, () -> index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList()));
    }

    @Test
    public void index_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD4 == 'd'";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD4 == 'd'";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_documentSpecific_hitTerm_test() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD4 == 'd'";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_shardRange_hitTerm_test() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD4 == 'd'";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD4 == 'e'";
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD4 == 'e'";
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    /**
     * Doc specific range should not find the second document
     *
     * @throws IOException
     *             for issues with read/write
     */
    @Test
    public void index_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD4 == 'd'";
        index_test(seekRange, query, false, addEvent("123.345.457"), Collections.emptyList());
    }

    /**
     * Shard range should find the second document
     *
     * @throws IOException
     *             for issues with read/write
     */
    @Test
    public void index_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD4 == 'd'";
        index_test(seekRange, query, false, addEvent("123.345.457"), Collections.singletonList(getBaseExpectedEvent("123.345.457")));
    }

    @Test
    public void index_trailingRegex_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ 'd.*'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_trailingRegex_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ 'd.*'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_trailingRegex_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ 'e.*'))";
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_trailingRegex_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ 'e.*'))";
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_trailingRegex_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ 'd.*'))";
        index_test(seekRange, query, false, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void index_trailingRegex_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ 'd.*'))";
        index_test(seekRange, query, false, addEvent("123.345.457"), Collections.singletonList(getBaseExpectedEvent("123.345.457")));
    }

    @Test
    public void index_leadingRegex_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*d'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_leadingRegex_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*d'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_leadingRegex_documentSpecific_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*e'))";
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_leadingRegex_shardRange_miss_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*e'))";
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_leadingRegex_documentSpecific_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*d'))";
        index_test(seekRange, query, false, addEvent("123.345.457"), Collections.emptyList());
    }

    @Test
    public void index_leadingRegex_shardRange_secondEvent_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "((_Value_ = true) && (EVENT_FIELD4 =~ '.*d'))";
        index_test(seekRange, query, false, addEvent("123.345.457"), Collections.singletonList(getBaseExpectedEvent("123.345.457")));
    }

    @Test
    public void tf_exceededValue_trailingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ 'b.*'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation_exceededValue_trailingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD2 !~ 'b.*'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    // alternate form of negation
    @Test
    public void tf_negation2_exceededValue_trailingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ 'b.*'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index_exceededValue_trailingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD2 !~ 'y.*'))";
        // note: correcting this marker caused the query to miss
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD2=y} does not satisfy the query
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    // alternate form of negation
    @Test
    public void tf_index2_exceededValue_trailingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ 'y.*'))";
        // note: correcting this marker caused the query to miss
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD2=y} does not satisfy the query
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_trailingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ 'b.*'))";
        // note: correcting this marker caused the query to hit
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD1=b} satisfies the query
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_trailingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ 'b.*'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation_exceededValue_trailingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 !~ 'b.*'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index_exceededValue_trailingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 !~ 'z.*'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation2_exceededValue_trailingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ 'b.*'))";
        tf_test(seekRange, query, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index2_exceededValue_trailingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ 'z.*'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_trailingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ 'b.*'))";
        // note: correcting the marker caused this query to hit
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD1=b} satisfies the query
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_leadingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ '.*b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation_exceededValue_leadingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD2 !~ '.*b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index_exceededValue_leadingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD2 !~ '.*x'))";
        // note: correcting this marker caused the query to miss
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD2=x} does not satisfy the query
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    // alternate form of negation
    @Test
    public void tf_negation2_exceededValue_leadingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ '.*b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    // alternate form of negation
    @Test
    public void tf_index2_exceededValue_leadingWildcard_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ '.*x'))";
        // note: correcting this marker caused the query to miss
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD2=x} does not satisfy the query
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_leadingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ '.*b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation_exceededValue_leadingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 !~ '.*b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index_exceededValue_leadingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 !~ '.*a'))";
        // note: correcting the marker caused this query to miss
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD1=a} does not satisfy the query
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    // alternate form of negation
    @Test
    public void tf_negation2_exceededValue_leadingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ '.*b'))";
        tf_test(seekRange, query, null, Collections.emptyList(), Collections.emptyList());
    }

    // alternate form of negation
    @Test
    public void tf_index2_exceededValue_leadingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ '.*a'))";
        // note: correcting the marker caused this query to miss
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD1=a} does not satisfy the query
        index_test(seekRange, query, true, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_leadingWildcard_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((_Value_ = true) && (TF_FIELD1 =~ '.*b'))";
        // note: correcting the marker caused this query to hit
        // this behavior is correct because the document {EVENT_FIELD1=a TF_FIELD1=b} satisfies the query
        event_test(seekRange, query, false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_negated_leadingWildcard_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ '.*z'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation_exceededValue_negated_leadingWildcard_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 !~ '.*z'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index_exceededValue_negated_leadingWildcard_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 !~ '.*z'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_negated_leadingWildcard_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ '.*z'))";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_negated_leadingWildcard_multiTerm_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ '.*b c'))";
        tf_test(seekRange, query, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_negated_leadingWildcard_multiTerm_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ '.*b c'))";
        tf_test(seekRange, query, null, Collections.emptyList(), Collections.emptyList());

    }

    @Test
    public void tf_exceededValue_negated_leadingWildcard_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD1 =~ '.*z'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_negated_leadingWildcard_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ '.*z'))";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_negated_leadingWildcardMissIndexOnly_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD4 =~ '.*z'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_negation_exceededValue_negated_leadingWildcardMissIndexOnly_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 !~ '.*z'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_index_exceededValue_negated_leadingWildcardMissIndexOnly_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 !~ '.*z'))";
        index_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_negated_leadingWildcardMissIndexOnly_documentSpecific_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ '.*z'))";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_exceededValue_negated_leadingWildcardMissIndexOnly_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD4 =~ '.*z'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    // terms 'a' and 'b' are adjacent, thus a valid phrase
    @Test
    public void tf_contentFunction_validPhrase_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((TF_FIELD1 =='a' && TF_FIELD1 =='b') && content:phrase(TF_FIELD1,termOffsetMap,'a','b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    // terms 'a' and 'c' do not appear adjacent
    @Test
    public void tf_contentFunction_invalidPhrase_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && ((TF_FIELD1 =='a' && TF_FIELD1 =='c') && content:phrase(TF_FIELD1,termOffsetMap,'a','c'))";
        tf_test(seekRange, query, new AbstractMap.SimpleEntry<>(null, null), Collections.emptyList(), Collections.emptyList());
    }

    // terms 'a' and 'b' are adjacent, thus a valid phrase
    @Test
    public void tf_contentFunction_validPhrase_docRange_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((TF_FIELD1 =='a' && TF_FIELD1 =='b') && content:phrase(TF_FIELD1,termOffsetMap,'a','b'))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_contentFunction_delayed_docRange_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 == 'a' && ((_Delayed_ = true) && (TF_FIELD1 == 'a' && TF_FIELD1 == 'b' && content:phrase(TF_FIELD1,termOffsetMap,'a','b')))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    // terms 'a' and 'c' do not appear adjacent
    @Test
    public void tf_contentFunction_invalidPhrase_docRange_test() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && ((TF_FIELD1 =='a' && TF_FIELD1 =='c') && content:phrase(TF_FIELD1,termOffsetMap,'a','c'))";
        tf_test(seekRange, query, new AbstractMap.SimpleEntry<>(null, null), Collections.emptyList(), Collections.emptyList());
    }

    // A && (phrase:'a,b' || phrase:'j,k')
    // Second phrase for TF_FIELD0 that does not appear in the document should be pruned from the TF FieldValues multimap.
    @Test
    public void tf_contentFunction_validPhrase_docRange_test2() throws IOException {
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 =='a' && (((TF_FIELD1 =='a' && TF_FIELD1 =='b') && content:phrase(TF_FIELD1,termOffsetMap,'a','b')) || "
                        + "((TF_FIELD0 =='j' && TF_FIELD0 =='k') && content:phrase(TF_FIELD0,termOffsetMap,'j','k')))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    // A && (phrase:'a,b' || phrase:'j,k')
    // Second phrase for TF_FIELD0 that does not appear in the document should be pruned from the TF FieldValues multimap.
    @Test
    public void tf_contentFunction_validPhrase_shardRange_test3() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && (((TF_FIELD1 =='a' && TF_FIELD1 =='b') && content:phrase(TF_FIELD1,termOffsetMap,'a','b')) || "
                        + "((TF_FIELD0 =='j' && TF_FIELD0 =='k') && content:phrase(TF_FIELD0,termOffsetMap,'j','k')))";
        tf_test(seekRange, query, getBaseExpectedEvent("123.345.456"), Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void tf_event_exceededValue_negated_leadingWildcardMissIndexOnly_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 =='a' && !((_Value_ = true) && (TF_FIELD2 =~ '.*z'))";
        event_test(seekRange, query, true, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void index_groupingNotation_rightGroupMustMatchFail_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "grouping:matchesInGroup(EVENT_FIELD1,'a1',EVENT_FIELD1,'a2')";

        List<Map.Entry<Key,Value>> groupingData = new ArrayList<>();
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.0", "a1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.B.B.C.1", "a2", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.C.B.C.2", "b1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.D.B.C.3", "b2", eventTimestamp));

        options.put(INCLUDE_GROUPING_CONTEXT, "true");

        groupingNotation_test(seekRange, query, true, groupingData, Collections.emptyList());
    }

    @Test
    public void index_groupingNotation_rightGroupMustMatchPass_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "grouping:matchesInGroup(EVENT_FIELD1,'a1',EVENT_FIELD1,'a2')";

        List<Map.Entry<Key,Value>> groupingData = new ArrayList<>();
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.0", "a1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.X.Y.Z.0", "a2", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.C.B.C.1", "b1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.D.B.C.1", "b2", eventTimestamp));

        Map.Entry<Key,Map<String,List<String>>> expectedEvent = Map.entry(getHitKey(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567"), new HashMap<>());

        expectedEvent.getValue().put("EVENT_FIELD1.A.B.C.0", new ArrayList<>(List.of("a1")));
        expectedEvent.getValue().put("EVENT_FIELD1.X.Y.Z.0", new ArrayList<>(List.of("a2")));
        expectedEvent.getValue().put("EVENT_FIELD1.C.B.C.1", new ArrayList<>(List.of("b1")));
        expectedEvent.getValue().put("EVENT_FIELD1.D.B.C.1", new ArrayList<>(List.of("b2")));

        options.put(INCLUDE_GROUPING_CONTEXT, "true");

        groupingNotation_test(seekRange, query, false, groupingData, Collections.singletonList(expectedEvent));
    }

    @Test
    public void index_matchesInGroupLeft_rightGroupMustMatchPass_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "grouping:matchesInGroupLeft(EVENT_FIELD1,'a1',EVENT_FIELD1,'a2', 0)";

        List<Map.Entry<Key,Value>> groupingData = new ArrayList<>();
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.0", "a1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.X.Y.Z.0", "a2", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.C.B.C.1", "b1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.D.B.C.1", "b2", eventTimestamp));

        Map.Entry<Key,Map<String,List<String>>> expectedEvent = Map.entry(getHitKey(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567"), new HashMap<>());

        expectedEvent.getValue().put("EVENT_FIELD1.A.B.C.0", new ArrayList<>(List.of("a1")));
        expectedEvent.getValue().put("EVENT_FIELD1.X.Y.Z.0", new ArrayList<>(List.of("a2")));
        expectedEvent.getValue().put("EVENT_FIELD1.C.B.C.1", new ArrayList<>(List.of("b1")));
        expectedEvent.getValue().put("EVENT_FIELD1.D.B.C.1", new ArrayList<>(List.of("b2")));

        options.put(INCLUDE_GROUPING_CONTEXT, "true");

        // prefix must match and A.B.C does not match X.Y.Z
        groupingNotation_test(seekRange, query, true, groupingData, Collections.singletonList(expectedEvent));
    }

    @Test
    public void index_groupingNotationEnabled_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "grouping:matchesInGroup(EVENT_FIELD1,'a1',EVENT_FIELD1,'a2')";

        List<Map.Entry<Key,Value>> groupingData = new ArrayList<>();
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.0", "a1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.B.B.C.0", "a2", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.C.B.C.1", "b1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.D.B.C.1", "b2", eventTimestamp));

        Map.Entry<Key,Map<String,List<String>>> expectedEvent = Map.entry(getHitKey(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567"), new HashMap<>());
        expectedEvent.getValue().put("EVENT_FIELD1.A.B.C.0", new ArrayList<>(List.of("a1")));
        expectedEvent.getValue().put("EVENT_FIELD1.B.B.C.0", new ArrayList<>(List.of("a2")));
        expectedEvent.getValue().put("EVENT_FIELD1.C.B.C.1", new ArrayList<>(List.of("b1")));
        expectedEvent.getValue().put("EVENT_FIELD1.D.B.C.1", new ArrayList<>(List.of("b2")));

        options.put(INCLUDE_GROUPING_CONTEXT, "true");

        groupingNotation_test(seekRange, query, false, groupingData, Collections.singletonList(expectedEvent));
    }

    @Test
    public void index_groupingNotationDisabled_shardRange_test() throws IOException {
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 == 'b1' && grouping:matchesInGroup(EVENT_FIELD1,'a1',EVENT_FIELD1,'a2', 1)";

        List<Map.Entry<Key,Value>> groupingData = new ArrayList<>();
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.0", "a1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.0", "a2", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.1", "b1", eventTimestamp));
        groupingData.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567", "EVENT_FIELD1.A.B.C.1", "b2", eventTimestamp));

        Map.Entry<Key,Map<String,List<String>>> expectedEvent = Map.entry(getHitKey(DEFAULT_ROW, DEFAULT_DATATYPE, "123.345.567"), new HashMap<>());
        List<String> values = new ArrayList<>();
        values.add("a1");
        values.add("a2");
        values.add("b1");
        values.add("b2");
        expectedEvent.getValue().put("EVENT_FIELD1", values);

        options.put(INCLUDE_GROUPING_CONTEXT, "false");

        groupingNotation_test(seekRange, query, false, groupingData, Collections.singletonList(expectedEvent));
    }

    @Test
    public void most_recent_unique() throws IOException {
        List<Map.Entry<Key,Value>> otherData = new ArrayList<>();
        // uid=123.345.456 at ts=11 will be added during event_test
        // add three events at timestamp 11, 12, 13; we should get the most recent event with unique EVENT_FIELD2
        otherData.addAll(addEvent("123.345.457", 12));
        otherData.addAll(addEvent("123.345.458", 13));

        Map.Entry<Key,Map<String,List<String>>> hitOverride = getBaseExpectedEvent("123.345.458");

        Map<String,String> additionalOptions = new HashMap<>();
        additionalOptions.put(UNIQUE_FIELDS, "EVENT_FIELD2[ALL]");
        additionalOptions.put(QueryParameters.MOST_RECENT_UNIQUE, "true");
        Range seekRange = getShardRange();
        String query = "EVENT_FIELD1 == 'a' && EVENT_FIELD4 == 'd' && EVENT_FIELD6 == 'f' && f:most_recent_unique('EVENT_FIELD2')";
        event_test(seekRange, query, false, hitOverride, otherData, Collections.EMPTY_LIST, additionalOptions);
    }

    /**
     * A teardown rebuilds the iterator and seeks it again just after the last key it returned. The most recent unique transform reloads the documents it
     * persisted before the teardown, and must not hand back the ones that precede the new seek range.
     */
    @Test
    public void most_recent_unique_after_teardown() throws IOException {
        List<Map.Entry<Key,Value>> listSource = configureTestData(11);
        listSource.addAll(addEvent("123.345.457", 12));
        listSource.addAll(addEvent("123.345.458", 13));
        baseIterator = new SortedListKeyValueIterator(listSource);

        configureIterator();
        options.put(QUERY, "EVENT_FIELD1 == 'a' && EVENT_FIELD4 == 'd' && EVENT_FIELD6 == 'f' && f:most_recent_unique('EVENT_FIELD2')");
        options.put(INDEX_ONLY_FIELDS, "");
        options.put(UNIQUE_FIELDS, "EVENT_FIELD2[ALL]");
        options.put(QueryParameters.MOST_RECENT_UNIQUE, "true");

        List<Map.Entry<Key,Document>> results = lookupTask.lookupWithTeardown(baseIterator, options, iterEnv, getShardRange());
        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }

        eval(results, Collections.singletonList(getBaseExpectedEvent("123.345.458")));
    }

    @Test
    public void unique_after_teardown_with_unsorted_uids() throws IOException {
        assumeTrue(QueryIterator.class.equals(getIteratorClass()), "Exercises the base iterator's unsorted field-index resume");

        String uidA = UID.builder().newId("event A".getBytes(StandardCharsets.UTF_8)).toString();
        String uidB = UID.builder().newId("event B".getBytes(StandardCharsets.UTF_8)).toString();
        assertNotEquals(uidA, uidB);

        // Assign x to the later event key so the field-index scan encounters it first.
        boolean aSortsLater = getEvent("EVENT_FIELD4", "d", uidA, 11).compareTo(getEvent("EVENT_FIELD4", "d", uidB, 11)) > 0;
        String firstUid = aSortsLater ? uidA : uidB;
        String secondUid = aSortsLater ? uidB : uidA;
        assertTrue(getFI("EVENT_FIELD4", "x", firstUid, 11).compareTo(getFI("EVENT_FIELD4", "y", secondUid, 12)) < 0);
        assertTrue(getEvent("EVENT_FIELD4", "x", firstUid, 11).compareTo(getEvent("EVENT_FIELD4", "y", secondUid, 12)) > 0);
        List<Map.Entry<Key,Value>> data = new ArrayList<>(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, firstUid, "EVENT_FIELD4", "x", 11));
        data.addAll(addIndexedField(DEFAULT_ROW, DEFAULT_DATATYPE, secondUid, "EVENT_FIELD4", "y", 12));
        baseIterator = new SortedListKeyValueIterator(data);

        configureIterator();
        options.put(QUERY, "((_Value_ = true) && (EVENT_FIELD4 =~ '[xy]'))");
        options.put(SORTED_UIDS, "false");
        options.put(UNIQUE_FIELDS, "EVENT_FIELD4[ALL]");

        List<Map.Entry<Key,Document>> results = lookupTask.lookupWithTeardown(baseIterator, options, iterEnv, getShardRange());
        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }

        assertEquals(List.of(firstUid, secondUid),
                        results.stream().map(result -> result.getKey().getColumnFamily().toString().split("\0")[2]).collect(Collectors.toList()));
    }

    protected void configureIterator() {
        lookupTask.setTypeMetadata(typeMetadata);
    }

    protected void event_test(Range seekRange, String query, boolean miss, Map.Entry<Key,Map<String,List<String>>> hitOverride,
                    List<Map.Entry<Key,Value>> otherData, List<Map.Entry<Key,Map<String,List<String>>>> otherHits) throws IOException {
        event_test(seekRange, query, miss, hitOverride, otherData, otherHits, Collections.EMPTY_MAP);

        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }
    }

    /**
     * Simulate a full table scan against an event data (only) query
     *
     * @param seekRange
     *            the seek range
     * @throws IOException
     *             IOException for issues with read/write
     */
    protected void event_test(Range seekRange, String query, boolean miss, Map.Entry<Key,Map<String,List<String>>> hitOverride,
                    List<Map.Entry<Key,Value>> otherData, List<Map.Entry<Key,Map<String,List<String>>>> otherHits, Map<String,String> additionalOptions)
                    throws IOException {
        // configure source
        List<Map.Entry<Key,Value>> listSource = configureTestData(11);
        listSource.addAll(otherData);

        baseIterator = new SortedListKeyValueIterator(listSource);

        configureIterator();

        // configure specific query options
        options.put(QUERY, query);
        // none
        options.put(INDEX_ONLY_FIELDS, "");

        options.putAll(additionalOptions);

        List<Map.Entry<Key,Document>> results = lookupTask.lookup(baseIterator, options, iterEnv, Collections.singletonList(seekRange));

        List<Map.Entry<Key,Map<String,List<String>>>> hits = new ArrayList<>();
        if (miss) {
            hits.add(new AbstractMap.SimpleEntry<>(null, null));
        } else {
            if (hitOverride != null) {
                hits.add(hitOverride);
            } else {
                hits.add(getBaseExpectedEvent("123.345.456"));
            }
        }
        hits.addAll(otherHits);
        eval(results, hits);

        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }
    }

    protected void groupingNotation_test(Range seekRange, String query, boolean miss, List<Map.Entry<Key,Value>> otherData,
                    List<Map.Entry<Key,Map<String,List<String>>>> hitOverride) throws IOException {
        // configure source
        List<Map.Entry<Key,Value>> listSource = configureTestData(11);
        listSource.addAll(otherData);

        baseIterator = new SortedListKeyValueIterator(listSource);

        configureIterator();

        options.put(QUERY, query);

        List<Map.Entry<Key,Document>> results = lookupTask.lookup(baseIterator, options, iterEnv, Collections.singletonList(seekRange));

        List<Map.Entry<Key,Map<String,List<String>>>> hits = new ArrayList<>();
        if (miss) {
            hits.add(new AbstractMap.SimpleEntry<>(null, null));
        } else {
            hits.addAll(hitOverride);
        }

        eval(results, hits);

        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }
    }

    /**
     * Simulate an indexed query
     *
     * @param seekRange
     *            the seek range
     * @throws IOException
     *             IOException for issues with read/write
     */
    protected void index_test(Range seekRange, String query, boolean miss, List<Map.Entry<Key,Value>> otherData,
                    List<Map.Entry<Key,Map<String,List<String>>>> otherHits) throws IOException {
        // configure source
        List<Map.Entry<Key,Value>> listSource = configureTestData(11);
        listSource.addAll(otherData);

        baseIterator = new SortedListKeyValueIterator(listSource);

        configureIterator();

        // configure specific query options
        options.put(QUERY, query);
        // none
        options.put(INDEX_ONLY_FIELDS, "");

        List<Map.Entry<Key,Document>> results = lookupTask.lookup(baseIterator, options, iterEnv, Collections.singletonList(seekRange));

        List<Map.Entry<Key,Map<String,List<String>>>> hits = new ArrayList<>();
        if (miss) {
            hits.add(new AbstractMap.SimpleEntry<>(null, null));
        } else {
            hits.add(getBaseExpectedEvent("123.345.456"));
        }
        hits.addAll(otherHits);
        eval(results, hits);

        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }
    }

    /**
     * Simulate an index only query
     *
     * @param seekRange
     *            the seek range
     * @throws IOException
     *             IOException for issues with read/write
     */
    protected void indexOnly_test(Range seekRange, String query, boolean miss, List<Map.Entry<Key,Value>> otherData,
                    List<Map.Entry<Key,Map<String,List<String>>>> otherHits) throws IOException {
        // configure source
        List<Map.Entry<Key,Value>> listSource = configureTestData(11);
        listSource.addAll(otherData);

        baseIterator = new SortedListKeyValueIterator(listSource);

        configureIterator();

        // configure specific query options
        options.put(QUERY, query);
        // we need term frequencies
        options.put(TERM_FREQUENCIES_REQUIRED, "true");
        // set to be the index only fields required for the query?
        options.put(INDEX_ONLY_FIELDS, "INDEX_ONLY_FIELD1,INDEX_ONLY_FIELD2,INDEX_ONLY_FIELD3,TF_FIELD4");
        // set because we have index only fields used
        options.put(CONTAINS_INDEX_ONLY_TERMS, "true");

        List<Map.Entry<Key,Document>> results = lookupTask.lookup(baseIterator, options, iterEnv, Collections.singletonList(seekRange));

        List<Map.Entry<Key,Map<String,List<String>>>> hits = new ArrayList<>();
        if (miss) {
            hits.add(new AbstractMap.SimpleEntry<>(null, null));
        } else {
            // define the base hit
            Map.Entry<Key,Map<String,List<String>>> hit = getBaseExpectedEvent("123.345.456");
            hit.getValue().put("INDEX_ONLY_FIELD1", List.of("apple"));
            hits.add(hit);
        }

        hits.addAll(otherHits);
        eval(results, hits);

        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }
    }

    /**
     * Simulate a TF query
     *
     * @throws IOException
     *             IOException for issues with read/write
     */
    protected void tf_test(Range seekRange, String query, Map.Entry<Key,Map<String,List<String>>> hit, List<Map.Entry<Key,Value>> otherData,
                    List<Map.Entry<Key,Map<String,List<String>>>> otherHits) throws IOException {
        // configure source
        List<Map.Entry<Key,Value>> listSource = configureTestData(11);
        listSource.addAll(otherData);

        baseIterator = new SortedListKeyValueIterator(listSource);

        configureIterator();

        // configure specific query options
        options.put(QUERY, query);
        // we need term frequencies
        options.put(TERM_FREQUENCIES_REQUIRED, "true");
        // set to be the index only fields required for the query?
        options.put(INDEX_ONLY_FIELDS, "INDEX_ONLY_FIELD1,INDEX_ONLY_FIELD2,INDEX_ONLY_FIELD3,TF_FIELD4");
        // set to be the term frequency fields required for the query?
        options.put(TERM_FREQUENCY_FIELDS, "TF_FIELD0,TF_FIELD1,TF_FIELD2,TF_FIELD4");

        List<Map.Entry<Key,Document>> results = lookupTask.lookup(baseIterator, options, iterEnv, Collections.singletonList(seekRange));

        List<Map.Entry<Key,Map<String,List<String>>>> hits = new ArrayList<>();
        if (hit != null) {
            hits.add(hit);
        }

        hits.addAll(otherHits);
        eval(results, hits);

        if (filter != null && mockingDetails(filter).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(filter));
        }
        if (iterEnv != null && mockingDetails(iterEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(iterEnv));
        }
        if (pluginEnv != null && mockingDetails(pluginEnv).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(pluginEnv));
        }
    }

    @Test
    public void event_isNotNull_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        event_test(seekRange, "EVENT_FIELD2 == 'b' && not(EVENT_FIELD3 == null)", false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_isNotNull_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange(null);
        event_test(seekRange, "EVENT_FIELD2 == 'b' && not(EVENT_FIELD3 == null)", false, null, Collections.emptyList(), Collections.emptyList());

    }

    @Test
    public void event_isNotNullFunction_documentSpecific_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        event_test(seekRange, "EVENT_FIELD2 == 'b' && filter:isNotNull(EVENT_FIELD3)", false, null, Collections.emptyList(), Collections.emptyList());
    }

    @Test
    public void event_isNotNullFunction_shardRange_test() throws IOException {
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange(null);
        event_test(seekRange, "EVENT_FIELD2 == 'b' && filter:isNotNull(EVENT_FIELD3)", false, null, Collections.emptyList(), Collections.emptyList());
    }

    // The term fetched by the delayed context is not added to the returned document.
    @Test
    public void test_fetchDelayedIndexOnlyTerm_addTermToHitTerms() throws IOException {
        options.put(JexlEvaluation.HIT_TERM_FIELD, "true");
        // build the seek range for a document specific pull
        Range seekRange = getDocumentRange("123.345.456");
        String query = "EVENT_FIELD1 == 'a' && ((_Delayed_ = true) && INDEX_ONLY_FIELD1 == 'apple')";
        indexOnly_test(seekRange, query, false, Collections.emptyList(), Collections.emptyList());
    }

    protected Key getHitKey(String row, String dataType, String uid) {
        return new Key(row, dataType + Constants.NULL + uid);
    }

    protected Map.Entry<Key,Map<String,List<String>>> getBaseExpectedEvent(String uid) {
        return getBaseExpectedEvent(DEFAULT_ROW, DEFAULT_DATATYPE, uid);
    }

    protected Map.Entry<Key,Map<String,List<String>>> getBaseExpectedEvent(String row, String dataType, String uid) {
        Key hitKey = getHitKey(row, dataType, uid);
        Map<String,List<String>> expectedDocument = new HashMap<>();
        expectedDocument.put("EVENT_FIELD1", List.of("a"));
        expectedDocument.put("EVENT_FIELD2", List.of("b"));
        expectedDocument.put("EVENT_FIELD3", List.of("c"));
        expectedDocument.put("EVENT_FIELD4", List.of("d"));
        expectedDocument.put("EVENT_FIELD5", List.of("e"));
        expectedDocument.put("EVENT_FIELD6", List.of("f"));

        // non-normalized form
        expectedDocument.put("TF_FIELD1", List.of("a,, b,,, c,,"));
        expectedDocument.put("TF_FIELD2", List.of(",x, ,y, ,z,"));

        return Map.entry(hitKey, expectedDocument);
    }

    protected boolean isExpectHitTerm() {
        return options.get(HIT_LIST) != null && Boolean.parseBoolean(options.get(HIT_LIST));
    }

    protected void eval(List<Map.Entry<Key,Document>> results, List<Map.Entry<Key,Map<String,List<String>>>> toEval) throws IOException {
        for (Map.Entry<Key,Map<String,List<String>>> evalPair : toEval) {
            eval(results, evalPair.getKey(), evalPair.getValue());
        }
        // there should be no other hits
        assertTrue(results.isEmpty(), "Should be no more results");
    }

    /**
     * Deserialize and evaluate the document, expects 0 to 1 documents
     *
     * @param docKeyHit
     *            the expected hit Key, null if no hit expected
     * @param docKeys
     *            the expected values
     * @throws IOException
     *             IOException for issues with read/write
     */
    protected void eval(List<Map.Entry<Key,Document>> results, Key docKeyHit, Map<String,List<String>> docKeys) throws IOException {
        // asserts for a hit or miss
        if (docKeyHit == null) {
            assertTrue(results.isEmpty());
        } else {
            assertFalse(results.isEmpty(), "Expected hit, but got none");
            Map.Entry<Key,Document> entry = results.remove(0);
            Key next = entry.getKey();
            assertNotNull(next);
            assertEquals(docKeyHit.getRow().toString(), next.getRow().toString());
            assertEquals(docKeyHit.getColumnFamily().toString(), next.getColumnFamily().toString());

            // asserts for document build
            Document d = entry.getValue();
            assertNotNull(d);

            // -1 is for RECORD_ID field and -1 for HIT_LIST if configured
            int baseSize = d.getDictionary().size() - 1;
            int docSize = isExpectHitTerm() ? baseSize - 1 : baseSize;

            assertEquals(docKeys.keySet().size(), docSize,
                            "Unexpected doc size: " + d.getDictionary().size() + "\nGot: " + docSize + "\n" + "expected: " + docKeys);

            // validate the hit list
            assertEquals((d.getDictionary().get(JexlEvaluation.HIT_TERM_FIELD) != null), isExpectHitTerm(),
                            "HIT_TERM presence expected: " + isExpectHitTerm() + " actual: " + (d.getDictionary().get(JexlEvaluation.HIT_TERM_FIELD) != null));

            // verify hits for each specified field
            for (String field : docKeys.keySet()) {
                List<String> expected = docKeys.get(field);
                if (expected.size() == 1) {
                    // verify the only doc
                    Attribute<?> docAttr = d.getDictionary().get(field);
                    assertNotNull(docAttr, "missing expected field " + field);
                    if (docAttr instanceof Attributes) {
                        // Special handling of Content attributes, typically when TermFrequencies are looked up.
                        // TFs append Content attributes which results in Attributes coming back instead of a single Attribute
                        Set<?> datas = (Set<?>) docAttr.getData();
                        Set<String> dataStrings = datas.stream().map(Object::toString).collect(Collectors.toSet());
                        boolean stringsMatch = dataStrings.contains(expected.get(0));
                        assertTrue(stringsMatch, field + ": value: " + docAttr.getData() + " did not match expected value: " + expected.get(0));
                    } else {
                        boolean stringsMatch = docAttr.getData().toString().equals(expected.get(0));
                        assertTrue(stringsMatch, field + ": value: " + docAttr.getData() + " did not match expected value: " + expected.get(0));
                    }
                } else {
                    assertNotNull(d.getDictionary().get(field), "null expected field: " + field);
                    // the data should be a set, verify it matches expected
                    Object dictData = d.getDictionary().get(field).getData();
                    assertNotNull(dictData);
                    assertTrue(dictData instanceof Set,
                                    "Expected " + expected.size() + " values for '" + field + "' found 1, '" + dictData + "'\nexpected: " + expected);
                    Set<?> dictSet = (Set<?>) dictData;
                    assertEquals(dictSet.size(), expected.size(), "Expected " + expected.size() + " values for '" + field + "' found " + dictSet.size()
                                    + "\nfound: " + dictSet + "\nexpected: " + expected);
                    for (Attribute<?> attribute : (Iterable<Attribute<?>>) dictSet) {
                        String foundString = attribute.getData().toString();
                        assertTrue(expected.remove(foundString), "could not find " + foundString + " in results! Still had " + expected);
                    }
                    // verify that the expected set is now empty
                    assertEquals(0, expected.size());
                }
            }
        }
    }

    // support methods
    protected Key getTF(String field, String value, String uid, long eventTimestamp) {
        return getTF(DEFAULT_ROW, field, value, DEFAULT_DATATYPE, uid, eventTimestamp);
    }

    protected Key getTF(String row, String field, String value, String dataType, String uid, long eventTimestamp) {
        // CQ = dataType\0UID\0Normalized field value\0Field name
        return new Key(row, "tf", dataType + Constants.NULL_BYTE_STRING + uid + Constants.NULL_BYTE_STRING + value + Constants.NULL_BYTE_STRING + field,
                        eventTimestamp);
    }

    // Generate TermFrequencyOffsets from a key
    protected Value getTFValue(int position) {
        TermWeight.Info info = TermWeight.Info.newBuilder().addTermOffset(position).addPrevSkips(0)
                        .addScore(TermWeightPosition.positionScoreToTermWeightScore(0.5f)).setZeroOffsetMatch(true).build();
        return new Value(info.toByteArray());
    }

    protected Key getFI(String field, String value, String uid, long eventTimestamp) {
        return getFI(DEFAULT_ROW, field, value, DEFAULT_DATATYPE, uid, eventTimestamp);
    }

    protected Key getFI(String row, String field, String value, String dataType, String uid) {
        return getFI(row, field, value, dataType, uid, eventTimestamp);
    }

    protected Key getFI(String row, String field, String value, String dataType, String uid, long ts) {
        return new Key(row, "fi" + Constants.NULL_BYTE_STRING + field.toUpperCase(),
                        value + Constants.NULL_BYTE_STRING + dataType + Constants.NULL_BYTE_STRING + uid, ts);
    }

    protected Key getEvent(String field, String value, String uid, long eventTimestamp) {
        return getEvent(DEFAULT_ROW, field, value, DEFAULT_DATATYPE, uid, eventTimestamp);
    }

    protected Key getEvent(String row, String field, String value, String dataType, String uid, long eventTimestamp) {
        return new Key(row, dataType + Constants.NULL + uid, field + Constants.NULL + value, eventTimestamp);
    }
}
