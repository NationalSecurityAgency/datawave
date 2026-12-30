package datawave.query.iterator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.query.iterator.filter.FieldIndexKeyDataTypeFilter;

public class FieldIndexOnlyQueryIteratorTest {

    private FieldIndexOnlyQueryIterator iterator;
    private Map<String,String> options;

    @BeforeEach
    public void setup() {
        iterator = new FieldIndexOnlyQueryIterator();
        options = new HashMap<>();
        options.put(QueryOptions.QUERY, "FOO == 'bar'");
        options.put(QueryOptions.INDEX_ONLY_FIELDS, "FOO");
        options.put(QueryOptions.START_TIME, "3");
        options.put(QueryOptions.END_TIME, "4");
        options.put(QueryOptions.DATATYPE_FILTER, "typeA,typeB");
    }

    @Test
    public void testFiNextSeekIsPassedToDataTypeFilter() {
        options.put(QueryOptions.FI_NEXT_SEEK, "12");

        assertTrue(iterator.validateOptions(options));
        assertEquals(12, iterator.getFiNextSeek());
        assertEquals(12, getDataTypeFilter().getMaxNextCount());
    }

    @Test
    public void testFiNextSeekIsDisabledByDefault() {
        assertTrue(iterator.validateOptions(options));
        assertEquals(-1, iterator.getFiNextSeek());
        assertEquals(-1, getDataTypeFilter().getMaxNextCount());
    }

    private FieldIndexKeyDataTypeFilter getDataTypeFilter() {
        return (FieldIndexKeyDataTypeFilter) iterator.fieldIndexKeyDataTypeFilter;
    }
}
