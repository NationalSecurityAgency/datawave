package datawave.core.common.jackson;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.TreeSet;

import org.junit.jupiter.api.Test;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;

public class NonBlankStringCollectionSerializerTest {

    // @formatter:off
    private static final JsonMapper mapper = JsonMapper.builder()
                    .addModule(new SimpleModule().addSerializer(new NonBlankStringCollectionSerializer()))
                    .build();
    // @formatter:on

    @Test
    public void testEmptyCollection() throws JsonProcessingException {
        assertSerialized("[]", Collections.emptySet());
    }

    @Test
    public void testNullAndBlankElementsAreSkipped() throws JsonProcessingException {
        assertSerialized("[\"a\",\"b\"]", Arrays.asList(null, "a", "", " ", "\t\n", "b", null));
    }

    @Test
    public void testOnlyNullAndBlankElements() throws JsonProcessingException {
        assertSerialized("[]", Arrays.asList(null, "", " "));
    }

    @Test
    public void testElementsAreNotTrimmed() throws JsonProcessingException {
        assertSerialized("[\" a \"]", List.of(" a "));
    }

    @Test
    public void testSpecialCharactersAreEscaped() throws JsonProcessingException {
        assertSerialized("[\"a,b\",\"c\\\"d\",\"e\\\\f\"]", List.of("a,b", "c\"d", "e\\f"));
    }

    @Test
    public void testCollectionTypes() throws JsonProcessingException {
        List<String> values = List.of("a", "b");
        assertSerialized("[\"a\",\"b\"]", values);
        assertSerialized("[\"a\",\"b\"]", new LinkedHashSet<>(values));
        assertSerialized("[\"a\",\"b\"]", new TreeSet<>(values));
        // noinspection RedundantUnmodifiable
        assertSerialized("[\"a\",\"b\"]", Collections.unmodifiableCollection(values));
    }

    private void assertSerialized(String expected, Collection<String> collection) throws JsonProcessingException {
        assertEquals(expected, mapper.writeValueAsString(collection));
    }
}
