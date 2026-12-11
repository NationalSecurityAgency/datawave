package datawave.test.framework.generators.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.List;

import org.junit.jupiter.api.Test;

import datawave.data.type.LcNoDiacriticsType;
import datawave.test.framework.FieldMetadata;
import datawave.test.framework.generators.query.term.EqTerm;
import datawave.test.framework.generators.query.term.IsNotNullTerm;
import datawave.test.framework.generators.query.term.IsNullTerm;
import datawave.test.framework.generators.query.term.NeTerm;
import datawave.test.framework.util.MetadataColumn;

class SingleTermFactoryTest extends BaseQueryMetadataFactoryTest {

    @Override
    protected QueryMetadataFactory getQueryMetadataFactory() {
        return new SingleTermFactory(new EqTerm(), fields);
    }

    @Test
    @Override
    void testIdealConditions() {
        List<Integer> eventIds = List.of(1, 2, 3);
        FieldMetadata field = createIndexed();
        field.setValues(List.of("1", "2", "3"));
        field.setEventIds(eventIds);
        field.setNormalizers(List.of(new LcNoDiacriticsType()));
        fields.add(field);

        // three values spread across three events, so each value identifies exactly one event rather than all of them
        List<QueryMetadata> expected = new ArrayList<>();
        expected.add(QueryMetadata.of("INDEXED == '1'", "INDEXED == '1'", List.of(1)));
        expected.add(QueryMetadata.of("INDEXED == '2'", "INDEXED == '2'", List.of(2)));
        expected.add(QueryMetadata.of("INDEXED == '3'", "INDEXED == '3'", List.of(3)));
        executeTest(expected);
    }

    /**
     * A negated term has no partner to be interpreted against, so it cannot stand alone as a query. The factory rejects it at construction rather than
     * generating a query whose expected ids would be wrong.
     */
    @Test
    void testNegatedTermRejectedAtConstruction() {
        assertThrows(IllegalStateException.class, () -> new SingleTermFactory(new NeTerm(), fields));
        assertThrows(IllegalStateException.class, () -> new SingleTermFactory(new IsNullTerm(), fields));
    }

    /**
     * A term whose text names no value is applied once per field, not once per value, so a field with three values still yields a single query.
     */
    @Test
    void testValueIndependentTermProducesOneQueryPerField() {
        FieldMetadata field = createIndexed();
        field.setValues(List.of("1", "2", "3"));
        field.setEventIds(List.of(1, 2, 3));
        field.setNormalizers(List.of(new LcNoDiacriticsType()));
        fields.add(field);

        SingleTermFactory factory = new SingleTermFactory(new IsNotNullTerm(), fields);

        List<QueryMetadata> results = factory.getQueries();
        assertEquals(1, results.size(), "isNotNull does not name a value, so three values still give one query");
        assertEquals("filter:isNotNull(INDEXED)", results.get(0).getQuery());
        assertEquals("!(INDEXED == null)", results.get(0).getPlan());
        assertEquals(List.of(1, 2, 3), results.get(0).getIds());
    }

    /**
     * Every field in the source contributes its own queries.
     */
    @Test
    void testEveryFieldContributesQueries() {
        FieldMetadata first = createIndexed();
        first.setValues(List.of("1"));
        first.setEventIds(List.of(1));
        first.setNormalizers(List.of(new LcNoDiacriticsType()));

        FieldMetadata second = new FieldMetadata("INDEXED_2");
        second.setMetadataColumns(List.of(MetadataColumn.I, MetadataColumn.E));
        second.setValues(List.of("2"));
        second.setEventIds(List.of(2));
        second.setNormalizers(List.of(new LcNoDiacriticsType()));

        fields.add(first);
        fields.add(second);

        List<QueryMetadata> expected = new ArrayList<>();
        expected.add(QueryMetadata.of("INDEXED == '1'", "INDEXED == '1'", List.of(1)));
        expected.add(QueryMetadata.of("INDEXED_2 == '2'", "INDEXED_2 == '2'", List.of(2)));
        executeTest(expected);
    }

    /**
     * The query text carries the original value while the plan carries the normalized one, which is what lets a test assert the planner's own normalization.
     */
    @Test
    void testPlanCarriesTheNormalizedValue() {
        FieldMetadata field = createIndexed();
        field.setValues(List.of("Alpha"));
        field.setEventIds(List.of(1));
        field.setNormalizers(List.of(new LcNoDiacriticsType()));
        fields.add(field);

        List<QueryMetadata> expected = new ArrayList<>();
        expected.add(QueryMetadata.of("INDEXED == 'Alpha'", "INDEXED == 'alpha'", List.of(1)));
        executeTest(expected);
    }

    @Test
    void testValuesWithTheSameNormalizationShareExpectedEvents() {
        FieldMetadata field = createIndexed();
        field.setValues(List.of("Alpha", "alpha", "Other"));
        field.setEventIds(List.of(1, 2, 3, 4));
        field.setNormalizers(List.of(new LcNoDiacriticsType()));
        fields.add(field);

        executeTest(List.of(QueryMetadata.of("INDEXED == 'Alpha'", "INDEXED == 'alpha'", List.of(1, 2, 4)),
                        QueryMetadata.of("INDEXED == 'alpha'", "INDEXED == 'alpha'", List.of(1, 2, 4)),
                        QueryMetadata.of("INDEXED == 'Other'", "INDEXED == 'other'", List.of(3))));
    }

    /**
     * A numeric field name is prefixed with a dollar sign, since JEXL cannot parse an identifier that starts with a digit.
     */
    @Test
    void testNumericFieldNamesAreDollarPrefixed() {
        FieldMetadata field = new FieldMetadata("1FIELD");
        field.setMetadataColumns(List.of(MetadataColumn.I, MetadataColumn.E));
        field.setFieldNumeric(true);
        field.setValues(List.of("a"));
        field.setEventIds(List.of(1));
        field.setNormalizers(List.of(new LcNoDiacriticsType()));
        fields.add(field);

        List<QueryMetadata> expected = new ArrayList<>();
        expected.add(QueryMetadata.of("$1FIELD == 'a'", "$1FIELD == 'a'", List.of(1)));
        executeTest(expected);
    }

    @Test
    void testNullFieldMetadataRejectedAtConstruction() {
        assertThrows(NullPointerException.class, () -> new SingleTermFactory(new EqTerm(), null));
    }

    @Test
    void testEmptyFieldListProducesNoQueries() {
        SingleTermFactory factory = new SingleTermFactory(new EqTerm(), List.of());
        assertTrue(factory.getQueries().isEmpty());
    }
}
