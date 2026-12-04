package datawave.ingest.annotation.projection;

import static datawave.annotation.projection.AnnotationProjectionTestCases.BASELINE_PROFILES_RESOURCE;
import static datawave.annotation.projection.AnnotationProjectionTestCases.JSON;
import static datawave.annotation.projection.AnnotationProjectionTestCases.annotation;
import static datawave.annotation.projection.AnnotationProjectionTestCases.content;
import static datawave.annotation.projection.AnnotationProjectionTestCases.read;
import static datawave.annotation.projection.AnnotationProjectionTestCases.sourceAccepted;
import static datawave.annotation.projection.AnnotationProjectionTestCases.text;
import static datawave.annotation.projection.AnnotationProjectionTestCases.unbound;
import static datawave.annotation.projection.AnnotationProjectionTestCases.unicode;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.TaskAttemptID;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.task.TaskAttemptContextImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.util.JsonFormat;

import datawave.annotation.data.v1.AccumuloAnnotationSerializer;
import datawave.annotation.data.v1.AccumuloAnnotationSourceSerializer;
import datawave.annotation.protobuf.v1.Annotation;
import datawave.annotation.protobuf.v1.AnnotationSource;
import datawave.annotation.protobuf.v1.Segment;
import datawave.data.type.NumberType;
import datawave.data.type.Type;
import datawave.ingest.annotation.mapreduce.input.SimpleAnnotationRecordReader;
import datawave.ingest.data.TypeRegistry;

/**
 * Checks the ingest responsibilities that follow or surround semantic projection: DataWave Type normalization, supported JSON record framing and conversion of
 * accepted annotations to Accumulo keys and values. Shared inputs come from the core projection test artifact; expected answers remain independently authored.
 * <p>
 * These tests call the existing Types, reader and persistence serializers. The core AnnotationProjectorTest separately executes projection. Integrated
 * preparation, index writes and scanner/readback checks remain separate; producing serialized keys and values here does not perform an Accumulo write.
 */
class IngestAnnotationProjectionFixtureContractTest {
    @TempDir
    java.nio.file.Path temp;

    /**
     * Checks the consumer's NumberType against the literal normalized score answers supplied by the shared cases. Parsing and score presence are covered in the
     * core fixture suite; this check owns normalization only. An absent score has no normalized term.
     */
    @ParameterizedTest(name = "score-normalization-{0}")
    @MethodSource("datawave.annotation.projection.AnnotationProjectionTestCases#scoreCases")
    void scoreLiteralNormalization(String id, Float score, String expectedText, String expectedResult, String normalized) {
        if (score == null) {
            assertNull(normalized);
        } else {
            assertEquals(normalized, new NumberType().normalize(expectedText));
        }
    }

    /**
     * Checks the normalized terms in the independent logical-field goldens using the Types declared in their profiles. The values are already formatted
     * expected answers; this test does not run the projector or assert routed table output.
     */
    @ParameterizedTest(name = "{0}")
    //@formatter:off
    @ValueSource(strings = {
            "extraction-single-region",
            "extraction-multiple-regions",
            "binary-label",
            "multiclass-label",
            "extension-numeric-boolean-projection"
    })
    //@formatter:on
    void independentLogicalGoldenNormalization(String id) throws Exception {
        //@formatter:off
        assertFieldNormalization(
                read("expected/" + id + ".json").path("logicalFields"),
                id.startsWith("extension-") ?
                        "configuration/exact-extension-profile.json" :
                        BASELINE_PROFILES_RESOURCE
        );
        //@formatter:on
    }

    /**
     * Normalizes the literal fields in {@code oracles/field-format-cases.json}, including score and padding variants. The expected values are read directly
     * from the resource rather than produced by the projector, keeping this Type check independent of expression evaluation.
     */
    @Test
    void variantFieldAnswersStayIndependentAndNormalize() throws Exception {
        for (JsonNode row : read("oracles/field-format-cases.json").path("cases")) {
            assertFieldNormalization(row.path("logicalFields"), BASELINE_PROFILES_RESOURCE);
        }
    }

    /**
     * Looks up each expected field's configured Type, creates that Type and normalizes the field's literal value. The result must match the independently
     * stored normalized term.
     * <p>
     * Only Type compatibility is checked here. Reading the profile as JSON does not exercise registry loading, policy validation, expression evaluation or
     * storage flags.
     *
     * @param fields
     *            expected logical-field entries containing base, value and normalized properties
     * @param resource
     *            the profile document path relative to the fixture resource directory
     */
    private static void assertFieldNormalization(JsonNode fields, String resource) throws Exception {
        JsonNode profiles = read(resource);
        Map<String,String> classes = new HashMap<>();

        //@formatter:off
        profiles.path("profiles").forEach(
                profile -> profile.path("datawave").path("fields").fields().forEachRemaining(
                        field -> classes.put(field.getKey(), field.getValue().path("typeClass").asText())
                )
        );
        //@formatter:on

        for (JsonNode field : fields) {
            Type<?> type = (Type<?>) Class.forName(classes.get(field.path("base").asText())).getConstructor().newInstance();
            assertEquals(field.path("normalized").asText(), type.normalize(field.path("value").asText()), field.toString());
        }
    }

    /**
     * Serializes the independently expected source in each reference case and checks its Accumulo key and decoded payload. The expected hash columns build the
     * accepted state; the supplied-input columns describe a separate preparation scenario and do not drive source completion in this test.
     */
    @ParameterizedTest(name = "source-reference-{0}")
    @MethodSource("datawave.annotation.projection.AnnotationProjectionTestCases#sourceReferences")
    void sourceRowMatchesLiteralIdentity(String variant, String suppliedShort, String suppliedLong, String reference, String expectedShort, String expectedLong)
                    throws Exception {
        // This checks persistence of the independently expected source. Separate preparation tests
        // must run sourceInput(...) through source completion and reference validation.
        Annotation accepted = sourceAccepted(variant, expectedShort, expectedLong);
        Map.Entry<Key,Value> entry = new AccumuloAnnotationSourceSerializer().serialize(accepted.getSource()).next();
        //@formatter:off
        assertEquals(
                new Key(expectedLong, "d", "test-engine\0test-model-v1\0" + expectedShort, "PUBLIC", 1795392000000L),
                entry.getKey()
        );
        //@formatter:on
        assertEquals(accepted.getSource(), AnnotationSource.parseFrom(entry.getValue().get()));
    }

    /**
     * Runs the actual baseline reader against temporary files using single-object, NDJSON, adjacent-object and root-array framing. A malformed root must fail
     * during initialization before an event is read. The test closes its input and resets the shared type registry after every case.
     * <p>
     * This establishes framing behavior, not the future byte/node/depth guards or downstream preparation and indexing.
     */
    @ParameterizedTest
    @ValueSource(strings = {"single-object", "ndjson", "adjacent-objects", "root-array", "malformed-root"})
    void actualBaselineReaderFraming(String framing) throws Exception {
        String first = text("raw/extraction-single-region.json");
        String second = JsonFormat.printer().print(unbound(content("FUTURE", "Future-v1").build(), true));
        String data;
        switch (framing) {
            case "single-object":
                data = first;
                break;
            case "ndjson":
                data = first + "\n" + second + "\n";
                break;
            case "adjacent-objects":
                data = first + second;
                break;
            case "root-array":
                data = "[" + first + "," + second + "]";
                break;
            default:
                data = text("raw/reader-malformed-root.json");
        }
        java.nio.file.Path file = temp.resolve(framing + ".json");
        Files.writeString(file, data);
        Configuration configuration = new Configuration();
        configuration.addResource(getClass().getResource("/config/all-config.xml"));
        configuration.addResource(getClass().getResource("/config/test-annotation-ingest-config.xml"));
        TypeRegistry.reset();
        TypeRegistry.getInstance(configuration);
        try (SimpleAnnotationRecordReader recordReader = new SimpleAnnotationRecordReader() {
            @Override
            public synchronized void close() throws IOException {
                try {
                    if (reader != null) {
                        reader.close();
                    }
                } finally {
                    super.close();
                }
            }
        }) {
            FileSplit split = new FileSplit(new org.apache.hadoop.fs.Path(file.toUri()), 0, Files.size(file), null);
            TaskAttemptContextImpl context = new TaskAttemptContextImpl(configuration, new TaskAttemptID());
            if (framing.equals("malformed-root")) {
                assertThrows(RuntimeException.class, () -> recordReader.initialize(split, context));
                return;
            }
            recordReader.initialize(split, context);
            recordReader.setInputDate(1795392000000L);
            List<String> types = new ArrayList<>();
            while (recordReader.nextKeyValue()) {
                types.add(JSON.readTree(recordReader.getEvent().getRawData()).path("annotationType").asText());
            }
            //@formatter:off
            assertEquals(
                    framing.equals("single-object") ? List.of("TEXT_EXTRACTION") : List.of("TEXT_EXTRACTION", "FUTURE"),
                    types
            );
            //@formatter:on
        } finally {
            TypeRegistry.reset();
        }
    }

    /**
     * Checks that the authored event and index entries use terms from the independent logical-field answers. This catches stale labels in column qualifiers and
     * reverse-index rows without running the future projector or indexing handler. Empty event and field-index payloads are intentional: their terms are stored
     * in the key.
     */
    @ParameterizedTest
    @ValueSource(strings = {"binary-label", "extraction-single-region", "independent-value-routes"})
    void eventAndIndexGoldenTermsMatchLogicalAnswers(String id) throws Exception {
        String logicalId = id.equals("independent-value-routes") ? "extraction-single-region" : id;
        Set<List<String>> eventTerms = new HashSet<>(), indexTerms = new HashSet<>(), reverseTerms = new HashSet<>();
        for (JsonNode field : read("expected/" + logicalId + ".json").path("logicalFields")) {
            eventTerms.add(List.of(field.path("field").asText(), field.path("value").asText()));
            indexTerms.add(List.of(field.path("base").asText(), field.path("normalized").asText()));
            reverseTerms.add(List.of(field.path("base").asText(), new StringBuilder(field.path("normalized").asText()).reverse().toString()));
        }
        for (JsonNode mutation : read("expected/" + id + "-mutations.json").path("mutations")) {
            String family = mutation.path("columnFamily").asText();
            String qualifier = mutation.path("columnQualifier").asText();
            String row = mutation.path("row").asText();
            switch (mutation.path("table").asText()) {
                case "shard":
                    if (family.startsWith("fi\0")) {
                        assertTrue(indexTerms.contains(List.of(family.substring(3), qualifier.substring(0, qualifier.indexOf('\0')))), mutation.toString());
                    } else {
                        int separator = qualifier.indexOf('\0');
                        assertTrue(eventTerms.contains(List.of(qualifier.substring(0, separator), qualifier.substring(separator + 1))), mutation.toString());
                    }
                    assertEquals("empty", mutation.path("value").path("kind").asText(), mutation.toString());
                    break;
                case "shardIndex":
                    assertTrue(indexTerms.contains(List.of(family, row)), mutation.toString());
                    break;
                case "shardReverseIndex":
                    assertTrue(reverseTerms.contains(List.of(family, row)), mutation.toString());
                    break;
                default:
                    break;
            }
        }
    }

    /**
     * Compares the existing annotation/source serializers with complete independent persistence keys, typed values and submission counts. Matching as a
     * multiset retains duplicates while allowing incidental iteration order to differ.
     * <p>
     * Event and index entries may be present in the same golden file, but this test compares only annotation/source persistence. It does not verify the
     * coordinating handler, mapper counters, storage retention or readback.
     */
    @ParameterizedTest
    //@formatter:off
    @ValueSource(strings = {
            "extraction-single-region",
            "extraction-multiple-regions",
            "binary-label",
            "profile-miss",
            "ordering-unicode-missing-id"
    })
    //@formatter:on
    void persistenceMatchesIndependentGoldenAsMultiset(String id) throws Exception {
        Annotation accepted;
        switch (id) {
            case "profile-miss":
                accepted = content("FUTURE", "Future-v1").build();
                break;
            case "ordering-unicode-missing-id":
                accepted = unicode(false);
                break;
            default:
                accepted = annotation("accepted/" + id + ".json");
        }
        Map<List<Object>,Integer> actual = new HashMap<>(), expected = new HashMap<>();
        //@formatter:off
        new AccumuloAnnotationSerializer()
                .serialize(accepted)
                .forEachRemaining(entry -> add(
                        actual,
                        "datawave.annotation",
                        entry.getKey(),
                        entry.getValue().getSize() == 0 ? ByteString.EMPTY : parseSegment(entry.getValue())
                ));
        new AccumuloAnnotationSourceSerializer()
                .serialize(accepted.getSource())
                .forEachRemaining(entry -> add(
                        actual,
                        "datawave.annotationSource",
                        entry.getKey(),
                        parseSource(entry.getValue())
                ));
        //@formatter:on
        JsonNode golden = read("expected/" + id + "-mutations.json");
        for (JsonNode mutation : golden.path("mutations")) {
            if (!mutation.path("table").asText().startsWith("datawave.annotation")) {
                continue;
            }
            Object value = ByteString.EMPTY;
            switch (mutation.path("value").path("kind").asText()) {
                case "protobuf-source":
                    value = accepted.getSource();
                    break;
                case "protobuf-segment":
                    value = accepted.getSegments(mutation.path("value").path("acceptedSegment").asInt());
                    break;
                default:
                    break;
            }
            //@formatter:off
            Key key = new Key(
                    mutation.path("row").asText(),
                    mutation.path("columnFamily").asText(),
                    mutation.path("columnQualifier").asText(),
                    mutation.path("visibility").asText(),
                    mutation.path("timestamp").asLong()
            );
            //@formatter:on
            add(expected, mutation.path("table").asText(), key, value);
        }
        assertEquals(expected, actual);
        assertEquals(golden.path("counts").path("persistence").asInt(), actual.values().stream().mapToInt(Integer::intValue).sum());
    }

    /**
     * Decodes a serialized segment for comparison by protobuf content rather than raw bytes. Invalid bytes fail the test with the parsing exception retained as
     * the cause.
     */
    private static Segment parseSegment(Value value) {
        try {
            return Segment.parseFrom(value.get());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Decodes a serialized source for comparison by protobuf content, including its maps. Invalid bytes fail the test with the parsing exception retained as
     * the cause.
     */
    private static AnnotationSource parseSource(Value value) {
        try {
            return AnnotationSource.parseFrom(value.get());
        } catch (IOException e) {
            throw new AssertionError(e);
        }
    }

    /**
     * Records one serialized submission in an expected or actual multiset. Its identity is the destination table, complete Accumulo key and decoded value; an
     * identical submission increments the existing count rather than disappearing.
     * <p>
     * Decoded protobuf values compare by message content, so differences in map wire order do not affect the comparison. This helper only accumulates test
     * observations; it does not write data or model table compaction.
     *
     * @param rows
     *            the mutable map from submission identity to occurrence count
     * @param table
     *            the destination table name
     * @param key
     *            the complete key, including visibility and timestamp
     * @param value
     *            a decoded protobuf message, or {@link ByteString#EMPTY} for an empty value
     */
    private static void add(Map<List<Object>,Integer> rows, String table, Key key, Object value) {
        rows.merge(List.of(table, key, value), 1, Integer::sum);
    }

}
