package datawave.annotation.projection;

import static datawave.annotation.projection.ProjectionProperties.BINDINGS;
import static datawave.annotation.projection.ProjectionProperties.EXPRESSION;
import static datawave.annotation.projection.ProjectionProperties.FIELD;
import static datawave.annotation.projection.ProjectionProperties.FORMAT;
import static datawave.annotation.projection.ProjectionProperties.GROUPING;
import static datawave.annotation.projection.ProjectionProperties.HASH_STRATEGY;
import static datawave.annotation.projection.ProjectionProperties.ID;
import static datawave.annotation.projection.ProjectionProperties.KIND;
import static datawave.annotation.projection.ProjectionProperties.OMIT_BLANK;
import static datawave.annotation.projection.ProjectionProperties.OUTPUT;
import static datawave.annotation.projection.ProjectionProperties.REQUIRED;
import static datawave.annotation.projection.ProjectionProperties.SCOPE;
import static datawave.annotation.projection.ProjectionProperties.SELECTOR_DIALECT;
import static datawave.annotation.projection.ProjectionProperties.TRIM;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

import com.google.common.hash.Hashing;
import com.google.protobuf.Descriptors.Descriptor;

import datawave.annotation.protobuf.v1.Annotation;
import datawave.annotation.protobuf.v1.AnnotationSource;
import datawave.annotation.protobuf.v1.Segment;
import datawave.annotation.protobuf.v1.SegmentValue;

/**
 * Validated field mappings for one annotation type. Call {@link #compile(String, String, Map)} during configuration setup, then reuse the result when
 * {@link AnnotationProjector} processes annotations of that exact type.
 * <p>
 * Each binding identifies a base field name, the annotation properties to read, a text format and a grouping rule. Compilation checks these rules and copies
 * them into immutable definitions. The enclosing profile's DataWave Type, Analyzer and storage policies are validated separately by the caller.
 */
public final class CompiledSemanticProfile {
    private static final Pattern BASE = Pattern.compile("[A-Z][A-Z0-9_]*");
    private static final String SOURCE_LABEL_HASH_STRATEGY = "murmur3-32-unencoded-chars-v1";
    private static final String TRIM_STRATEGY = "java-string-trim";
    // Source-label grouping uses this synthetic segment label rather than an annotation segment's supplied identity.
    private static final String SYNTHETIC_ALL_LABEL = "ALL";
    private final String id;
    private final String annotationType;
    private final List<Binding> bindings;

    private CompiledSemanticProfile(String id, String annotationType, List<Binding> bindings) {
        this.id = id;
        this.annotationType = annotationType;
        this.bindings = List.copyOf(bindings);
    }

    /**
     * Compiles the {@code semantic} section of a parsed version-one profile. This section defines how annotation properties become field names and formatted
     * values. The test resource {@code configuration/baseline-profiles.json} contains complete examples for text extraction and content labels.
     * <p>
     * The caller parses the enclosing JSON document, rejects duplicate JSON keys and profile registrations, and validates protected fields and DataWave
     * execution policies. This method checks the semantic rules, including selector paths, formats, grouping and unique binding IDs. It does not load Type or
     * Analyzer classes, and subsequent changes to the supplied map do not change the compiled profile.
     *
     * @param id
     *            the nonblank profile identifier to include in diagnostics, retained exactly as supplied
     * @param annotationType
     *            the nonblank annotationType to accept, matched without aliases or case conversion
     * @param semantic
     *            the parsed semantic object containing selectorDialect, output and bindings
     * @return immutable field mappings that can be reused for annotations of the configured type
     * @throws ProjectionException
     *             if an identifier or semantic rule is invalid or unsupported
     */
    public static CompiledSemanticProfile compile(String id, String annotationType, Map<String,?> semantic) {
        SemanticDefinition.checkNonBlankString(id);
        SemanticDefinition.checkNonBlankString(annotationType);
        try {
            SemanticDefinition.checkInstanceOf(semantic, Map.class);
            SemanticDefinition.checkKeysExact(semantic, SELECTOR_DIALECT, OUTPUT, BINDINGS);
            if (!ScopedSelector.DIALECT.equals(SemanticDefinition.asString(semantic.get(SELECTOR_DIALECT)))) {
                throw new ProjectionException("Unsupported selector dialect");
            }
            Map<?,?> output = SemanticDefinition.asMap(semantic.get(OUTPUT));
            SemanticDefinition.checkKeysExact(output, TRIM, OMIT_BLANK);
            if (!TRIM_STRATEGY.equals(SemanticDefinition.asString(output.get(TRIM))) || !SemanticDefinition.asBoolean(output.get(OMIT_BLANK))) {
                throw new ProjectionException("Unsupported semantic output settings");
            }
            List<Binding> bindings = new ArrayList<>();
            Set<String> ids = new HashSet<>();
            for (Object entry : SemanticDefinition.asNonEmptyList(semantic.get(BINDINGS))) {
                Map<?,?> binding = SemanticDefinition.asMap(entry);
                String bindingId = SemanticDefinition.asNonBlankString(binding.get(ID));
                if (!ids.add(bindingId)) {
                    throw new ProjectionException("Duplicate binding id: " + bindingId);
                }
                try {
                    bindings.add(Binding.compile(binding, bindingId, id));
                } catch (ProjectionException invalid) {
                    throw new ProjectionException("Binding " + bindingId + ": " + invalid.getMessage(), invalid);
                }
            }
            return new CompiledSemanticProfile(id, annotationType, bindings);
        } catch (ProjectionException invalid) {
            throw new ProjectionException("Profile " + id + " (" + annotationType + "): " + invalid.getMessage(), invalid);
        }
    }

    /**
     * Returns the configured profile identifier used in diagnostics.
     *
     * @return the identifier exactly as supplied to {@link #compile(String, String, Map)}
     */
    public String id() {
        return id;
    }

    /**
     * Returns the annotationType this profile accepts. This identifies annotation content; it is separate from a DataWave Type used to normalize field values.
     *
     * @return the exact annotationType string, without aliases or case conversion
     */
    public String annotationType() {
        return annotationType;
    }

    /** Returns the immutable bindings in configuration order for the package's projector. */
    List<Binding> bindings() {
        return bindings;
    }

    enum Scope {
        ANNOTATION("annotation", Annotation.getDescriptor()),
        SOURCE("source", AnnotationSource.getDescriptor()),
        SEGMENT("segment", Segment.getDescriptor()),
        VALUE("value", SegmentValue.getDescriptor());

        final String name;
        final Descriptor descriptor;

        Scope(String name, Descriptor descriptor) {
            this.name = name;
            this.descriptor = descriptor;
        }

        static Scope named(String name) {
            for (Scope scope : values()) {
                if (scope.name.equals(name)) {
                    return scope;
                }
            }
            throw new ProjectionException("Unknown binding scope: " + name);
        }
    }

    enum Grouping {
        NONE, VALUE, SOURCE_LABEL
    }

    /**
     * Holds one binding's base field name, property expression, output format and grouping rule. Its profile/binding/scope description is prepared once so
     * failures can identify the responsible configuration.
     */
    static final class Binding {
        final String id;
        final String field;
        final Scope scope;
        final boolean required;
        final SemanticExpression expression;
        final ScalarFormat format;
        final Grouping grouping;
        final String allHash;
        final String context;

        private Binding(String id, String field, Scope scope, boolean required, SemanticExpression expression, ScalarFormat format, Grouping grouping,
                        String context) {
            this.id = id;
            this.field = field;
            this.scope = scope;
            this.required = required;
            this.expression = expression;
            this.format = format;
            this.grouping = grouping;
            this.allHash = grouping == Grouping.SOURCE_LABEL ? scalarHash(SYNTHETIC_ALL_LABEL) : null;
            this.context = context;
        }

        static Binding compile(Map<?,?> binding, String id, String profileId) {
            SemanticDefinition.checkKeysExact(binding, ID, SCOPE, FIELD, REQUIRED, EXPRESSION, FORMAT, GROUPING);
            String field = SemanticDefinition.asString(binding.get(FIELD));
            if (!BASE.matcher(field).matches()) {
                throw new ProjectionException("Invalid configured base field: " + field);
            }
            Scope scope = Scope.named(SemanticDefinition.asString(binding.get(SCOPE)));
            String context = "Profile " + profileId + ", binding " + id + ", scope " + scope.name;
            boolean required = SemanticDefinition.asBoolean(binding.get(REQUIRED));
            SemanticExpression expression = SemanticExpression.compile(binding.get(EXPRESSION), scope.descriptor, 1, context);
            ScalarFormat format = ScalarFormat.named(SemanticDefinition.asString(binding.get(FORMAT)));
            format.requireCompatible(expression.kind);
            Map<?,?> group = SemanticDefinition.asMap(binding.get(GROUPING));
            Grouping grouping;
            switch (SemanticDefinition.asString(group.get(KIND))) {
                case "none":
                    SemanticDefinition.checkKeysExact(group, KIND);
                    grouping = Grouping.NONE;
                    break;
                case "source-segment-value":
                    SemanticDefinition.checkKeysExact(group, KIND);
                    if (scope != Scope.VALUE) {
                        throw new ProjectionException("Value grouping requires value scope");
                    }
                    grouping = Grouping.VALUE;
                    break;
                case "source-all-label":
                    SemanticDefinition.checkKeysExact(group, KIND, HASH_STRATEGY);
                    if (scope != Scope.SOURCE || format != ScalarFormat.TEXT || !SOURCE_LABEL_HASH_STRATEGY.equals(group.get(HASH_STRATEGY))) {
                        throw new ProjectionException("Source-label grouping requires source scope, text and " + SOURCE_LABEL_HASH_STRATEGY);
                    }
                    grouping = Grouping.SOURCE_LABEL;
                    break;
                default:
                    throw new ProjectionException("Unknown grouping kind: " + group.get(KIND));
            }
            return new Binding(id, field, scope, required, expression, format, grouping, context);
        }
    }

    /**
     * Calculates the configured synthetic hash for ALL and composed source labels. It hashes the original Java characters and returns uppercase hexadecimal
     * text. Supplied annotation, source, segment and value identities are preserved rather than recalculated here.
     */
    static String scalarHash(String text) {
        return Hashing.murmur3_32_fixed().newHasher().putUnencodedChars(text).hash().toString().toUpperCase(java.util.Locale.ROOT);
    }
}
