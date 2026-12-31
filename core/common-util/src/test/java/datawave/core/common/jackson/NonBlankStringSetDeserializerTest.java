package datawave.core.common.jackson;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Set;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.module.SimpleModule;

public class NonBlankStringSetDeserializerTest {

    // @formatter:off
    private static final JsonMapper mapper = JsonMapper.builder()
                    .addModule(new SimpleModule().addDeserializer(Set.class, new NonBlankStringSetDeserializer()))
                    .build();
    // @formatter:on

    @Test
    public void testEmptyArray() throws JsonProcessingException {
        assertEquals(Set.of(), deserialize("[]"));
    }

    @Test
    public void testNullAndBlankElementsAreSkipped() throws JsonProcessingException {
        assertEquals(Set.of("a", "b"), deserialize("[null,\"a\",\"\",\" \",\"\\t\\n\",\"b\",null]"));
    }

    @Test
    public void testDuplicatesAreCollapsedAndOrderIsRetained() throws JsonProcessingException {
        assertEquals(List.of("c", "a", "b"), List.copyOf(deserialize("[\"c\",\"a\",\"c\",\"b\"]")));
    }

    @Test
    public void testElementsAreNotTrimmed() throws JsonProcessingException {
        assertEquals(Set.of(" a "), deserialize("[\" a \"]"));
    }

    @Test
    public void testSpecialCharacters() throws JsonProcessingException {
        assertEquals(Set.of("a,b", "c\"d", "e\\f"), deserialize("[\"a,b\",\"c\\\"d\",\"e\\\\f\"]"));
    }

    @Test
    public void testScalarsAreReadAsStrings() throws JsonProcessingException {
        assertEquals(Set.of("1", "2.5", "true"), deserialize("[1,2.5,true]"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", " ", "a,b", "\"a\"", "{\"a\":\"b\"}", "[\"a\""})
    public void testInputThatIsNotAnArray(String json) {
        assertThrows(JsonProcessingException.class, () -> deserialize(json));
    }

    /**
     * Nested arrays and objects are not strings, and must be rejected instead of being flattened or ending the set early.
     */
    @ParameterizedTest
    @ValueSource(strings = {"[[\"a\"],\"b\"]", "[{\"a\":\"b\"},\"c\"]"})
    public void testNestedStructures(String json) {
        assertThrows(JsonProcessingException.class, () -> deserialize(json));
    }

    private Set<String> deserialize(String json) throws JsonProcessingException {
        return mapper.readValue(json, TypeReferences.STRING_SET_TYPE);
    }
}
