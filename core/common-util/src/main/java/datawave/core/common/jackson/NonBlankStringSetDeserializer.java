package datawave.core.common.jackson;

import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Set;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.deser.std.StdDeserializer;

/**
 * Deserializes a JSON array to a set of strings, skipping elements that are null or blank. Elements are not trimmed, and the order of the array is retained.
 * Numbers and booleans are read as strings. Nested arrays and objects are rejected.
 *
 * @see NonBlankStringCollectionSerializer
 */
public class NonBlankStringSetDeserializer extends StdDeserializer<Set<String>> {

    public NonBlankStringSetDeserializer() {
        super(Set.class);
    }

    @Override
    public Set<String> deserialize(JsonParser parser, DeserializationContext context) throws IOException {
        if (parser.currentToken() != JsonToken.START_ARRAY) {
            context.handleUnexpectedToken(Set.class, parser);
        }

        Set<String> result = new LinkedHashSet<>();
        while (parser.nextToken() != JsonToken.END_ARRAY) {
            if (parser.currentToken() == JsonToken.VALUE_STRING) {
                String value = parser.getText();
                if (value != null && !value.isBlank()) {
                    result.add(value);
                }
            } else if (parser.currentToken().isStructStart()) {
                // Nested arrays and objects are not strings.
                context.handleUnexpectedToken(String.class, parser);
            } else if (parser.currentToken() != JsonToken.VALUE_NULL) {
                // Numbers and booleans are read as strings.
                String value = parser.getValueAsString();
                if (value != null && !value.isBlank()) {
                    result.add(value);
                }
            }
        }
        return result;
    }
}
