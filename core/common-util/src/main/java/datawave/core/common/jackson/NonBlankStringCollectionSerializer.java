package datawave.core.common.jackson;

import java.io.IOException;
import java.util.Collection;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.ser.std.StdSerializer;

/**
 * Serializes a collection of strings to a JSON array, skipping elements that are null or blank. Elements are not trimmed.
 *
 * @see NonBlankStringSetDeserializer
 */
public class NonBlankStringCollectionSerializer extends StdSerializer<Collection<String>> {

    public NonBlankStringCollectionSerializer() {
        super(Collection.class, false);
    }

    @Override
    public void serialize(Collection<String> collection, JsonGenerator gen, SerializerProvider provider) throws IOException {
        gen.writeStartArray();
        if (collection != null) {
            for (String value : collection) {
                if (value != null && !value.isBlank()) {
                    gen.writeString(value);
                }
            }
        }
        gen.writeEndArray();
    }
}
