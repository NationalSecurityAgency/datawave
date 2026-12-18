package datawave.query.transformer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import datawave.data.normalizer.Normalizer;
import datawave.data.type.LcNoDiacriticsType;
import datawave.data.type.NumberType;
import datawave.marking.MarkingFunctions;
import datawave.microservice.query.QueryImpl;
import datawave.query.QueryParameters;
import datawave.query.attributes.Document;
import datawave.query.attributes.TypeAttribute;
import datawave.query.common.grouping.GroupFields;
import datawave.query.config.ShardQueryConfiguration;
import datawave.query.function.deserializer.KryoDocumentDeserializer;
import datawave.query.function.serializer.KryoDocumentSerializer;
import datawave.query.iterator.GroupingIterator;
import datawave.query.transformer.annotation.AnnotationHitsTransformer;
import datawave.query.transformer.annotation.TermExtractor;

public class GroupingAnnotationTransformTest {

    @ParameterizedTest
    @CsvSource({"1,false", "1,true", "2,false", "2,true"})
    public void testAnnotationCleanupPreservesGroupedValuesAndAggregations(int redCount, boolean serialize) {
        GroupFields groupFields = GroupFields.from("COLOR,SHAPE");
        groupFields.setSumFields(Set.of("AMOUNT"));
        groupFields.setAverageFields(Set.of("AMOUNT"));
        groupFields.setCountFields(Set.of("AMOUNT"));
        QueryImpl settings = new QueryImpl();
        settings.addParameter(AnnotationHitsTransformer.ENABLED_PARAMETER, "true");
        settings.addParameter(QueryParameters.RETURN_FIELDS, "COLOR");
        ShardQueryConfiguration config = new ShardQueryConfiguration();
        config.setQuery(settings);
        config.setGroupFields(groupFields);
        config.setIncludeGroupingContext(false);

        // Enrichment forces grouping context on; no matching annotation terms are needed to exercise its cleanup path.
        AnnotationHitsTransformer annotations = new AnnotationHitsTransformer(config, "COLOR == 'RED'", new TermExtractor(Set.of("OTHER")),
                        Normalizer.LC_NO_DIACRITICS_NORMALIZER, null, null, 10, Set.of(), "HITS", Map.of("SHAPE", "shape"));
        annotations.initialize(settings, MarkingFunctions.Factory.createMarkingFunctions());
        assertTrue(config.getIncludeGroupingContext());

        GroupingTransform grouping = new GroupingTransform(groupFields, MarkingFunctions.Factory.createMarkingFunctions(), Long.MAX_VALUE);
        // Reuse both client transforms across batches, including updateConfig() as on a subsequent next() call.
        for (int batch = 0; batch < 2; batch++) {
            List<Map.Entry<Key,Document>> entries = new ArrayList<>();
            for (int i = 0; i < redCount; i++) {
                entries.add(document("RED", "CIRCLE", "10", "RED_AUTH", batch * 10 + i));
            }
            entries.add(document("BLUE", "SQUARE", "20", "BLUE_AUTH", batch * 10 + redCount));
            GroupingIterator iterator = new GroupingIterator(entries.iterator(), MarkingFunctions.Factory.createMarkingFunctions(), groupFields, entries.size(),
                            null);
            assertTrue(iterator.hasNext());
            Map.Entry<Key,Document> flattened = iterator.next();
            if (serialize) {
                byte[] bytes = new KryoDocumentSerializer().serialize(flattened.getValue());
                flattened = Map.entry(flattened.getKey(), new KryoDocumentDeserializer().deserialize(new ByteArrayInputStream(bytes)));
            }
            annotations.updateConfig(settings);
            assertNull(grouping.apply(annotations.apply(flattened)));
        }

        Map<String,Document> results = new HashMap<>();
        for (Map.Entry<Key,Document> result = grouping.flush(); result != null; result = grouping.flush()) {
            Document grouped = result.getValue();
            String color = ((TypeAttribute<?>) grouped.get("COLOR")).getType().getDelegateAsString();
            results.put(color, grouped);
        }
        assertEquals(Set.of("RED", "BLUE"), results.keySet());
        assertGroup(results.get("RED"), "CIRCLE", redCount * 2, redCount * 20, 10, "RED_AUTH");
        assertGroup(results.get("BLUE"), "SQUARE", 2, 40, 20, "BLUE_AUTH");
    }

    private static Map.Entry<Key,Document> document(String color, String shape, String amount, String visibility, int uid) {
        Key key = new Key("row", "datatype\0" + uid, "", visibility);
        Document document = new Document(key, true);
        document.put("COLOR", new TypeAttribute<>(new LcNoDiacriticsType(color), key, true), true);
        document.put("SHAPE", new TypeAttribute<>(new LcNoDiacriticsType(shape), key, true), true);
        document.put("AMOUNT", new TypeAttribute<>(new NumberType(amount), key, true), true);
        return Map.entry(key, document);
    }

    private static void assertGroup(Document document, String shape, int count, int sum, int average, String visibility) {
        assertNotNull(document);
        assertEquals(shape, ((TypeAttribute<?>) document.get("SHAPE")).getType().getDelegateAsString());
        assertNumber(document, "COUNT", count);
        assertNumber(document, "AMOUNT_SUM", sum);
        assertNumber(document, "AMOUNT_COUNT", count);
        assertNumber(document, "AMOUNT_AVERAGE", average);
        assertEquals(new ColumnVisibility(visibility), document.get("COLOR").getColumnVisibility());
        assertEquals(new ColumnVisibility(visibility), document.get("SHAPE").getColumnVisibility());
    }

    private static void assertNumber(Document document, String field, int value) {
        BigDecimal actual = ((NumberType) document.get(field).getData()).getDelegate();
        assertEquals(0, actual.compareTo(BigDecimal.valueOf(value)), field);
    }
}
