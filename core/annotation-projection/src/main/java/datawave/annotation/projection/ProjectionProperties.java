package datawave.annotation.projection;

/**
 * Names annotation properties and semantic configuration keys shared by projection lookups and validation. These constants keep the internal readers aligned;
 * operation names, format names and policy values remain with the types that interpret them.
 */
final class ProjectionProperties {
    // Protobuf JSON properties exposed in the prepared annotation view.
    static final String SOURCE = "source";
    static final String SEGMENTS = "segments";
    static final String VALUES = "values";
    static final String SEGMENT_HASH = "segmentHash";
    static final String VALUE_HASH = "valueHash";
    static final String EXTENSION = "extension";
    static final String CONFIGURATION = "configuration";
    static final String METADATA = "metadata";

    // Semantic profile, binding, expression and grouping keys.
    static final String SELECTOR_DIALECT = "selectorDialect";
    static final String OUTPUT = "output";
    static final String BINDINGS = "bindings";
    static final String TRIM = "trim";
    static final String OMIT_BLANK = "omitBlank";
    static final String ID = "id";
    static final String SCOPE = "scope";
    static final String FIELD = "field";
    static final String REQUIRED = "required";
    static final String EXPRESSION = "expression";
    static final String FORMAT = "format";
    static final String GROUPING = "grouping";
    static final String KIND = "kind";
    static final String HASH_STRATEGY = "hashStrategy";
    static final String OP = "op";
    static final String PATH = "path";
    static final String OPERAND = "operand";
    static final String OPERANDS = "operands";
    static final String DELIMITER = "delimiter";

    // Also names the value property in a protobuf map-entry descriptor.
    static final String VALUE = "value";

    private ProjectionProperties() {}
}
