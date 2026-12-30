package datawave.ingest.annotation.mapreduce.handler;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.io.InputStream;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import com.google.common.collect.HashMultimap;
import com.google.common.collect.LinkedListMultimap;
import com.google.common.collect.Multimap;

import datawave.annotation.data.AnnotationWriteException;
import datawave.annotation.protobuf.v1.Annotation;
import datawave.annotation.protobuf.v1.Segment;
import datawave.data.hash.UID;
import datawave.ingest.config.RawRecordContainerImpl;
import datawave.ingest.data.RawRecordContainer;
import datawave.ingest.data.TypeRegistry;
import datawave.ingest.mapreduce.job.BulkIngestKey;
import datawave.ingest.mapreduce.job.writer.AbstractContextWriter;
import datawave.ingest.test.StandaloneTaskAttemptContext;
import net.sf.saxon.s9api.SaxonApiException;

public class AnnotationHelperTest {
    private AnnotationHelper annotationHelper;
    private Configuration conf;
    private StandaloneTaskAttemptContext<Text,RawRecordContainer,BulkIngestKey,Value> ctx = null;
    private CachingContextWriter contextWriter;
    private MockStatusReporter statusReporter;

    @BeforeEach
    public void setupAnnotationHelper() {
        conf = new Configuration();
        conf.addResource(ClassLoader.getSystemResource("config/test-annotation-ingest-config.xml"));
        conf.addResource(ClassLoader.getSystemResource("config/test-annotation-transform-config.xml"));

        TypeRegistry.reset();
        TypeRegistry.getInstance(conf);

        annotationHelper = new AnnotationHelper(conf);
        statusReporter = new MockStatusReporter();
        ctx = new StandaloneTaskAttemptContext<>(conf, statusReporter);

        contextWriter = new CachingContextWriter();
        try {
            contextWriter.setup(ctx.getConfiguration(), false);
        } catch (IOException | InterruptedException e) {
            throw new RuntimeException("Error setting up context writer", e);
        }

    }

    @Test
    public void testGetTableNamesAndPriorities() {

        //@formatter:off
        String[] expectedTableNames = new String[] {
                conf.get(AnnotationHelper.ANNOTATION_TNAME),
                conf.get(AnnotationHelper.ANNOTATION_SOURCE_TNAME),
                conf.get(AnnotationHelper.TRUTHMARK_TNAME),
                conf.get(AnnotationHelper.TRUTHMARK_SOURCE_TNAME)
        };
        //@formatter:on

        assertArrayEquals(expectedTableNames, annotationHelper.getAnnotationTableNames(null));
        assertArrayEquals(expectedTableNames, annotationHelper.getAnnotationTableNames(new String[] {}));

        //@formatter:off
        String[] expectedTableNamesWithTest = new String[] {
                "test",
                expectedTableNames[0],
                expectedTableNames[1],
                expectedTableNames[2],
                expectedTableNames[3]
        };
        //@formatter:on

        assertArrayEquals(expectedTableNamesWithTest, annotationHelper.getAnnotationTableNames(new String[] {"test"}));

        //@formatter:off
        int[] expectedTablePriorities = new int[] {
                conf.getInt(AnnotationHelper.ANNOTATION_TABLE_LOAD_PRIORITY, -10),
                conf.getInt(AnnotationHelper.ANNOTATION_SOURCE_TABLE_LOAD_PRIORITY, -10),
                conf.getInt(AnnotationHelper.TRUTHMARK_TABLE_LOAD_PRIORITY, -10),
                conf.getInt(AnnotationHelper.TRUTHMARK_SOURCE_TABLE_LOAD_PRIORITY, -10)
        };
        //@formatter:on

        assertArrayEquals(expectedTablePriorities, annotationHelper.getAnnotationTableLoaderPriorities(null));
        assertArrayEquals(expectedTablePriorities, annotationHelper.getAnnotationTableLoaderPriorities(new int[] {}));

        //@formatter:off
        int[] expectedTablePrioritiesWithTest = new int[] {
                1,
                expectedTablePriorities[0],
                expectedTablePriorities[1],
                expectedTablePriorities[2],
                expectedTablePriorities[3]
        };
        //@formatter:on

        assertArrayEquals(expectedTablePrioritiesWithTest, annotationHelper.getAnnotationTableLoaderPriorities(new int[] {1}));
    }

    @ParameterizedTest
    @MethodSource("engineRoutingCases")
    public void testProcessEngineRouting(String configuredEngine, boolean expectTruthmark) throws IOException, InterruptedException, ParseException {
        AnnotationHelper helper = createRoutingHelper(configuredEngine);
        RawRecordContainer event = createRoutingEvent();

        helper.process(event, contextWriter, ctx, statusReporter, event.getId(), event.getVisibility().flatten(), event.getShardId().getBytes(),
                        event.getRawData());
        contextWriter.commit(ctx);

        assertAnnotationWrites(contextWriter.getCache(), event.getTimestamp(), expectTruthmark);
    }

    @ParameterizedTest
    @MethodSource("engineRoutingCases")
    public void testProcessBulkEngineRouting(String configuredEngine, boolean expectTruthmark) throws IOException, ParseException {
        AnnotationHelper helper = createRoutingHelper(configuredEngine);
        RawRecordContainer event = createRoutingEvent();

        Multimap<BulkIngestKey,Value> writes = helper.processBulk(event.getRawData(), event, HashMultimap.create());

        assertAnnotationWrites(writes, event.getTimestamp(), expectTruthmark);
    }

    private static Stream<Arguments> engineRoutingCases() {
        return Stream.of(Arguments.of(null, false), Arguments.of("", false), Arguments.of("testEngine", true), Arguments.of("TestEngine", false),
                        Arguments.of("test", false), Arguments.of("testEngine ", false));
    }

    private AnnotationHelper createRoutingHelper(String configuredEngine) {
        Configuration routingConf = new Configuration(conf);
        if (configuredEngine != null) {
            routingConf.set(AnnotationHelper.TRUTHMARK_ENGINE, configuredEngine);
        }
        routingConf.set(AnnotationHelper.TRUTHMARK_TNAME, "test.truthmark");
        routingConf.set(AnnotationHelper.TRUTHMARK_SOURCE_TNAME, "test.truthmarkSource");
        return new AnnotationHelper(routingConf);
    }

    private RawRecordContainer createRoutingEvent() throws IOException, ParseException {
        RawRecordContainer event = new EventWithShardId("20251107_1");
        event.setTimestamp(new SimpleDateFormat("yyyyMMdd").parse("20251107").getTime());
        event.setDataType(TypeRegistry.getType("annotation"));
        event.setVisibility(new ColumnVisibility("TEST_VISIBILITY"));
        event.setId(UID.parse("a.b.c"));
        try (InputStream in = ClassLoader.getSystemResourceAsStream("input/singleAnnotation.json")) {
            event.setRawData(in.readAllBytes());
        }
        return event;
    }

    private void assertAnnotationWrites(Multimap<BulkIngestKey,Value> writes, long time, boolean expectTruthmark) throws IOException {
        BulkIngestKey expectedKey = new BulkIngestKey(new Text(expectTruthmark ? "test.truthmark" : "datawave.annotation"),
                        new Key("20251107_1", "myannotation\0a.b.c\0testAnnotationType", "BAB72CC7\0seg\0testSegmentId1", "TEST_VISIBILITY", time));
        BulkIngestKey expectedSourceKey = new BulkIngestKey(new Text(expectTruthmark ? "test.truthmarkSource" : "datawave.annotationSource"),
                        new Key("F1A0463C207B3778B472B506F3F8351A", "d", "testEngine\u00006.7\u0000testAnalyticHash", new ColumnVisibility("PRIVATE"), time));
        assertEquals(Set.of(expectedKey.getTableName(), expectedSourceKey.getTableName()),
                        writes.keySet().stream().map(BulkIngestKey::getTableName).collect(Collectors.toSet()));
        assertTrue(writes.containsKey(expectedSourceKey));
        assertTrue(writes.containsKey(expectedKey));
        Segment segment = Segment.parseFrom(writes.get(expectedKey).iterator().next().get());
        assertEquals("testSegmentId1", segment.getSegmentHash());
    }

    @Test
    public void testProcessSingleAnnotationWithoutSource() throws IOException, InterruptedException, ParseException {
        // create test event record wrapper with minimum set of fields required for creating annotation mutations
        RawRecordContainer event = new EventWithShardId("20251107_1");

        long time = new SimpleDateFormat("yyyyMMdd").parse("20251107").getTime();
        event.setDataType(TypeRegistry.getType("annotation"));
        event.setTimestamp(time);
        event.setVisibility(new ColumnVisibility("TEST_VISIBILITY"));
        event.setId(UID.parse("a.b.c"));

        assertThrows(AnnotationWriteException.class, () -> {
            annotationHelper.process(event, contextWriter, ctx, statusReporter, event.getId(), event.getVisibility().flatten(), event.getShardId().getBytes(),
                            ClassLoader.getSystemResource("input/singleAnnotationWithoutSource.json").openStream().readAllBytes());
        }, "annotation without source is no longer allowed");
    }

    @Test
    public void testBuildAnnotation() throws IOException, SaxonApiException {
        RawRecordContainer event = new EventWithShardId("20251107_1");

        event.setDataType(TypeRegistry.getType("annotation"));
        event.setTimestamp(System.currentTimeMillis());

        Annotation annotation = annotationHelper.buildAnnotation(ClassLoader.getSystemResource("input/singleAnnotation.json").openStream().readAllBytes(),
                        event.getShardId().getBytes(), UID.parse("1.2.3"), "viz".getBytes(), event);

        assertEquals("myannotation", annotation.getDataType());
        assertEquals("1.2.3", annotation.getUid());
    }

    @Test
    public void testTransformJson() throws SaxonApiException, IOException {
        // transformation remaps values out segmentValue from json
        assertTrue(annotationHelper.transformJson(ClassLoader.getSystemResource("input/singleAnnotation.json").openStream().readAllBytes())
                        .contains("\"boundary\""));
    }

    @Test
    public void testDisabledTransformJson() throws SaxonApiException, IOException {
        conf = new Configuration();
        conf.addResource(ClassLoader.getSystemResource("config/test-annotation-ingest-config-notransform.xml"));

        TypeRegistry.reset();
        TypeRegistry.getInstance(conf);

        annotationHelper = new AnnotationHelper(conf);

        assertFalse(annotationHelper.transformJson(ClassLoader.getSystemResource("input/singleAnnotation.json").openStream().readAllBytes())
                        .contains("\"boundary\""));
    }

    public static class EventWithShardId extends RawRecordContainerImpl {
        private String shardId;

        public EventWithShardId(String shardId) {
            this.shardId = shardId;
        }

        @Override
        public String getShardId() {
            return shardId;
        }
    }

    private static class CachingContextWriter extends AbstractContextWriter<BulkIngestKey,Value> {
        private final Multimap<BulkIngestKey,Value> cache = LinkedListMultimap.create();

        @Override
        protected void flush(Multimap<BulkIngestKey,Value> entries, TaskInputOutputContext<?,?,BulkIngestKey,Value> context) {
            for (Map.Entry<BulkIngestKey,Value> entry : entries.entries()) {
                cache.put(entry.getKey(), entry.getValue());
            }
        }

        public Multimap<BulkIngestKey,Value> getCache() {
            return cache;
        }
    }
}
