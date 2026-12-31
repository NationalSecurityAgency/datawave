package datawave.core.common.jackson;

import java.util.Set;

import com.fasterxml.jackson.core.type.TypeReference;

public final class TypeReferences {

    /**
     * Type reference for {@code Set<String>} fields.
     */
    public static final TypeReference<Set<String>> STRING_SET_TYPE = new TypeReference<>() {};

    private TypeReferences() {
        throw new UnsupportedOperationException();
    }
}
