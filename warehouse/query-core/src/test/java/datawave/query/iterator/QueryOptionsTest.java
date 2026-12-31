package datawave.query.iterator;

import static datawave.query.iterator.QueryOptions.DOC_AGGREGATION_THRESHOLD_MS;
import static datawave.query.iterator.QueryOptions.EVENT_FIELD_SEEK;
import static datawave.query.iterator.QueryOptions.EVENT_NEXT_SEEK;
import static datawave.query.iterator.QueryOptions.FI_FIELD_SEEK;
import static datawave.query.iterator.QueryOptions.FI_NEXT_SEEK;
import static datawave.query.iterator.QueryOptions.QUERY;
import static datawave.query.iterator.QueryOptions.SEEKING_EVENT_AGGREGATION;
import static datawave.query.iterator.QueryOptions.TERM_FREQUENCY_AGGREGATION_THRESHOLD_MS;
import static datawave.query.iterator.QueryOptions.TF_FIELD_SEEK;
import static datawave.query.iterator.QueryOptions.TF_NEXT_SEEK;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;

import org.apache.accumulo.core.iterators.WrappingIterator;
import org.apache.log4j.Level;
import org.apache.log4j.Logger;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;

import datawave.query.DocumentSerialization;
import datawave.query.function.Equality;
import datawave.query.function.PrefixEquality;
import datawave.query.iterator.filter.EntryKeyIdentity;
import datawave.query.iterator.filter.FieldIndexKeyDataTypeFilter;
import datawave.query.util.TypeMetadata;
import datawave.query.util.TypeMetadataSerializer;

public class QueryOptionsTest {

    @BeforeAll
    public static void setupClass() {
        Logger.getLogger(QueryOptions.class).setLevel(Level.TRACE);
    }

    @Test
    public void testBuildFieldDataTypeMapFromSingleValueString() {
        String singleValueData = "k:v;";
        Map<String,Set<String>> expectedDataTypeMap = new HashMap<>();
        expectedDataTypeMap.put("k", Sets.newHashSet("v"));
        Map<String,Set<String>> fieldDataTypeMap = QueryOptions.buildFieldDataTypeMap(singleValueData);
        assertEquals(expectedDataTypeMap, fieldDataTypeMap, "Failed to parse single value option string");
    }

    @Test
    public void testBuildFieldDataTypeMapFromMultiValueString() {
        String multiValueData = "k:v;key:value";
        Map<String,Set<String>> expectedDataTypeMap = new HashMap<>();
        expectedDataTypeMap.put("k", Sets.newHashSet("v"));
        expectedDataTypeMap.put("key", Sets.newHashSet("value"));
        Map<String,Set<String>> fieldDataTypeMap = QueryOptions.buildFieldDataTypeMap(multiValueData);
        assertEquals(expectedDataTypeMap, fieldDataTypeMap, "Failed to parse multi-value option string");
    }

    @Test
    public void testBuildFieldDataTypeMapFromEmptyString() {
        String emptyData = "";
        Map<String,Set<String>> expectedDataTypeMap = new HashMap<>();
        Map<String,Set<String>> fieldDataTypeMap = QueryOptions.buildFieldDataTypeMap(emptyData);
        assertEquals(expectedDataTypeMap, fieldDataTypeMap, "Failed to parse empty option string");
    }

    @Test
    public void testBuildFieldDataTypeMapFromNullString() {
        String nulldata = null;
        Map<String,Set<String>> expectedDataTypeMap = new HashMap<>();
        Map<String,Set<String>> fieldDataTypeMap = QueryOptions.buildFieldDataTypeMap(nulldata);
        assertEquals(expectedDataTypeMap, fieldDataTypeMap, "Failed to parse null option string");
    }

    @Test
    public void testBuildFieldDataTypeMapFromBadString() {
        String badData = "k:k2:k3:v;";
        Map<String,Set<String>> expectedDataTypeMap = new HashMap<>();
        Map<String,Set<String>> fieldDataTypeMap = QueryOptions.buildFieldDataTypeMap(badData);
        assertEquals(expectedDataTypeMap, fieldDataTypeMap, "Failed to parse bad option string");
    }

    @Test
    public void testFetchDataTypeKeysFromSingleValueString() {
        String data = "k:v;";
        Set<String> expectedDataTypeKeys = Sets.newHashSet("k");
        Set<String> dataTypeKeys = QueryOptions.fetchDataTypeKeys(data);
        assertEquals(expectedDataTypeKeys, dataTypeKeys, "Failed to parse single value option string");
    }

    @Test
    public void testFetchDataTypeKeysFromMultiValueString() {
        String data = "k:v;key:value";
        Set<String> expectedDataTypeKeys = Sets.newHashSet("k", "key");
        Set<String> dataTypeKeys = QueryOptions.fetchDataTypeKeys(data);
        assertEquals(expectedDataTypeKeys, dataTypeKeys, "Failed to parse multi-value option string");
    }

    @Test
    public void testFetchDataTypeKeysFromEmptyString() {
        String data = "";
        Set<String> expectedDataTypeKeys = Sets.newHashSet();
        Set<String> dataTypeKeys = QueryOptions.fetchDataTypeKeys(data);
        assertEquals(expectedDataTypeKeys, dataTypeKeys, "Failed to parse empty option string");
    }

    @Test
    public void testFetchDataTypeKeysFromNullString() {
        String data = null;
        Set<String> expectedDataTypeKeys = Sets.newHashSet();
        Set<String> dataTypeKeys = QueryOptions.fetchDataTypeKeys(data);
        assertEquals(expectedDataTypeKeys, dataTypeKeys, "Failed to parse null option string");
    }

    @Test
    public void testSeekingConfiguration() {
        Map<String,String> optionsMap = new HashMap<>();
        optionsMap.put(QUERY, "set to avoid early return");
        optionsMap.put(FI_FIELD_SEEK, "10");
        optionsMap.put(FI_NEXT_SEEK, "11");
        optionsMap.put(EVENT_FIELD_SEEK, "12");
        optionsMap.put(EVENT_NEXT_SEEK, "13");
        optionsMap.put(TF_FIELD_SEEK, "14");
        optionsMap.put(TF_NEXT_SEEK, "15");
        optionsMap.put(SEEKING_EVENT_AGGREGATION, "true");

        QueryOptions options = new QueryOptions();

        // initial state
        assertEquals(-1, options.getFiFieldSeek());
        assertEquals(-1, options.getFiNextSeek());
        assertEquals(-1, options.getEventFieldSeek());
        assertEquals(-1, options.getEventNextSeek());
        assertEquals(-1, options.getTfFieldSeek());
        assertEquals(-1, options.getTfNextSeek());
        assertFalse(options.isSeekingEventAggregation());

        options.validateOptions(optionsMap);

        // expected state
        assertEquals(10, options.getFiFieldSeek());
        assertEquals(11, options.getFiNextSeek());
        assertEquals(12, options.getEventFieldSeek());
        assertEquals(13, options.getEventNextSeek());
        assertEquals(14, options.getTfFieldSeek());
        assertEquals(15, options.getTfNextSeek());
        assertTrue(options.isSeekingEventAggregation());
    }

    @Test
    public void testDocumentAndTermOffsetAggregationThresholds() {
        Map<String,String> optionsMap = new HashMap<>();
        optionsMap.put(QUERY, "query option required to validate");
        optionsMap.put(DOC_AGGREGATION_THRESHOLD_MS, "15000");
        optionsMap.put(TERM_FREQUENCY_AGGREGATION_THRESHOLD_MS, "10000");

        QueryOptions options = new QueryOptions();

        // initial state
        assertEquals(-1, options.getDocAggregationThresholdMs());
        assertEquals(-1, options.getTfAggregationThresholdMs());

        options.validateOptions(optionsMap);

        // expected state
        assertEquals(15000, options.getDocAggregationThresholdMs());
        assertEquals(10000, options.getTfAggregationThresholdMs());
    }

    @Test
    public void testGetEquality() {
        QueryOptions options = new QueryOptions();
        Equality equality = options.getEquality();
        assertEquals(PrefixEquality.class.getSimpleName(), equality.getClass().getSimpleName());
    }

    @Test
    public void testSimple() {
        Map<String,Set<String>> expected = new HashMap<>();

        expected.put("FIELD1", new HashSet<>(Arrays.asList("norm1", "norm2")));
        expected.put("FIELD2", new HashSet<>(Arrays.asList("norm1")));
        expected.put("FIELD3", new HashSet<>(Arrays.asList("norm1")));
        expected.put("FIELD4", new HashSet<>(Arrays.asList("norm1")));

        String data = QueryOptions.buildFieldNormalizerString(expected);
        Map<String,Set<String>> actual = QueryOptions.buildFieldDataTypeMap(data);

        assertEquals(expected, actual);
    }

    @Test
    public void testSingleField() {
        Map<String,Set<String>> expected = new HashMap<>();

        expected.put("FIELD1", new HashSet<>(Arrays.asList("norm1")));

        String data = QueryOptions.buildFieldNormalizerString(expected);
        Map<String,Set<String>> actual = QueryOptions.buildFieldDataTypeMap(data);

        assertEquals(expected, actual);
    }

    @Test
    public void testEmptyMap() {
        Map<String,Set<String>> expected = new HashMap<>();

        String data = QueryOptions.buildFieldNormalizerString(expected);
        Map<String,Set<String>> actual = QueryOptions.buildFieldDataTypeMap(data);

        assertEquals(expected, actual);
    }

    @Test
    public void testNoDataTypeFilter() {
        Map<String,String> noOpts = Collections.emptyMap();
        QueryOptions opts = new QueryOptions();
        opts.validateOptions(noOpts);
        assertSame(opts.getFieldIndexKeyDataTypeFilter(), EntryKeyIdentity.Function);
    }

    @Test
    public void testDataTypeFilter() {
        Map<String,String> opts = Maps.newHashMap();
        opts.put(QueryOptions.DATATYPE_FILTER, "foo,bar,meow");
        opts.put(QueryOptions.DISABLE_EVALUATION, "true");
        QueryOptions qopts = new QueryOptions();
        qopts.validateOptions(opts);
        assertTrue(qopts.getFieldIndexKeyDataTypeFilter() instanceof FieldIndexKeyDataTypeFilter);
    }

    @Test
    public void testTypeMetadataFromNativeStringFormat() {
        TypeMetadata expected = new TypeMetadata();
        expected.put("FIELD1", "ingestA", "LcNoDiacriticsType");
        expected.put("FIELD2", "ingestA", "NumberType");

        Map<String,String> optionsMap = new HashMap<>();
        optionsMap.put(QUERY, "set to avoid early return");
        optionsMap.put(QueryOptions.TYPE_METADATA, expected.toString());

        QueryOptions options = new QueryOptions();
        options.validateOptions(optionsMap);

        assertEquals(expected, options.getTypeMetadata());
    }

    @Test
    public void testTypeMetadataFromKryoFormat() {
        TypeMetadata expected = new TypeMetadata();
        expected.put("FIELD1", "ingestA", "LcNoDiacriticsType");
        expected.put("FIELD2", "ingestA", "NumberType");

        Map<String,String> optionsMap = new HashMap<>();
        optionsMap.put(QUERY, "set to avoid early return");
        optionsMap.put(QueryOptions.TYPE_METADATA, new TypeMetadataSerializer().serialize(expected));
        optionsMap.put(QueryOptions.TYPE_METADATA_KRYO, "true");

        QueryOptions options = new QueryOptions();
        options.validateOptions(optionsMap);

        assertEquals(expected, options.getTypeMetadata());
    }

    @Test
    public void testLargeOptionsBuffer() throws IOException {
        Random rand = new Random(System.currentTimeMillis());
        int maxSize = 2522222;
        byte[] buffer = new byte[maxSize];
        for (int i = 0; i < maxSize; i++) {
            buffer[i] = (byte) (rand.nextInt(25) + 97);
        }
        String initialString = new String(buffer);
        String compressedOptions = QueryOptions.compressOption(initialString, QueryOptions.UTF8);
        String decompressOptions = WrappedQueryOptions.decompressOption(compressedOptions, QueryOptions.UTF8);

        assertEquals(initialString.length(), decompressOptions.length());
        assertEquals(initialString, decompressOptions);
    }

    /**
     * The set of fields that do not need to be deep-copied.
     */
    private static final Set<String> NO_DEEP_COPY_FIELDS = Set.of("documentSerializer", "eventFilter", "fsCache", "statsdClient", "mapSerDe",
                    "allowFieldIndexEvaluation");

    /**
     * Fails when a field is added to {@link QueryOptions} but not to {@link QueryOptions#deepCopy(QueryOptions)}. The fields listed in
     * {@link #NO_DEEP_COPY_FIELDS} do not need to be copied: they are created on demand, are only used to parse the options, or are never read.
     */
    @Test
    public void testDeepCopyCopiesAllOtherFields() throws Exception {
        QueryOptions original = new QueryOptions();
        QueryOptions copy = new QueryOptions();
        List<Field> fields = new ArrayList<>();
        for (Field field : QueryOptions.class.getDeclaredFields()) {
            if (!Modifier.isStatic(field.getModifiers()) && !Modifier.isFinal(field.getModifiers())) {
                field.setAccessible(true);
                field.set(original, differentValue(field, field.get(original)));
                fields.add(field);
            }
        }

        copy.deepCopy(original);

        Set<String> notCopied = new TreeSet<>();
        for (Field field : fields) {
            if (!Objects.equals(field.get(original), field.get(copy))) {
                notCopied.add(field.getName());
            }
        }

        // Verify only the non-deep-copy fields were unaffected.
        assertEquals(new TreeSet<>(NO_DEEP_COPY_FIELDS), notCopied);
    }

    /**
     * Get a value for the field that is not equal to its default value
     */
    private static Object differentValue(Field field, Object defaultValue) {
        Class<?> type = field.getType();
        if (type == boolean.class || type == Boolean.class) {
            return !((Boolean) defaultValue);
        } else if (type == int.class) {
            return ((Integer) defaultValue) ^ 1;
        } else if (type == long.class) {
            return ((Long) defaultValue) ^ 1L;
        } else if (type == String.class) {
            return "not the default";
        } else if (type == Class.class) {
            return WrappingIterator.class;
        } else if (type == DocumentSerialization.ReturnType.class) {
            return DocumentSerialization.ReturnType.tostring;
        } else if (type == List.class) {
            return List.of("not the default");
        } else if (type == Set.class) {
            return Set.of("not the default");
        } else if (type == Map.class) {
            return Map.of("not", "the default");
        }
        return Mockito.mock(type);
    }

    private static class WrappedQueryOptions extends QueryOptions {
        protected static String decompressOption(final String buffer, Charset characterSet) throws IOException {
            return QueryOptions.decompressOption(buffer, characterSet);
        }
    }

}
