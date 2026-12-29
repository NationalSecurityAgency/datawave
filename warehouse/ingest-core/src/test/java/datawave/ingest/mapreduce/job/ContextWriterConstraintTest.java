package datawave.ingest.mapreduce.job;

import static datawave.ingest.mapreduce.job.ConstraintChecker.INITIALIZERS;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.google.common.collect.Multimap;
import com.google.common.collect.TreeMultimap;

import datawave.ingest.mapreduce.StandaloneTaskAttemptContext;
import datawave.ingest.mapreduce.job.writer.AbstractContextWriter;
import datawave.ingest.mapreduce.job.writer.BulkContextWriter;
import datawave.ingest.mapreduce.job.writer.EventStagingContextWriter;
import datawave.ingest.mapreduce.job.writer.LiveContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingBulkContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingLiveContextWriter;

/**
 * Tests verifying that Constraints are used properly within both BulkContextWriter and LiveContextWriter.
 */
public class ContextWriterConstraintTest {

    private Text eventTable = new Text("eventTable");
    private Text indexTable = new Text("indexTable");

    private ColumnVisibility goodVis = new ColumnVisibility("A&B");
    private ColumnVisibility badVis = new ColumnVisibility();

    private BulkIngestKey goodKey = new BulkIngestKey(eventTable, new Key("row", "fam", "qual", goodVis, 0L));
    private BulkIngestKey badKey = new BulkIngestKey(eventTable, new Key("row", "fam", "qual", badVis, 0L));
    private BulkIngestKey indexBadKey = new BulkIngestKey(indexTable, new Key("row", "fam", "qual", badVis, 0L));

    private Value value = new Value();

    private StandaloneTaskAttemptContext<?,?,BulkIngestKey,Value> bulkContext;
    private StandaloneTaskAttemptContext<?,?,Text,Mutation> liveContext;

    private BulkContextWriter bulkContextWriter;
    private LiveContextWriter liveContextWriter;
    private StreamingBulkContextWriter streamingBulkContextWriter;
    private StreamingLiveContextWriter streamingLiveContextWriter;
    private EventStagingContextWriter<BulkIngestKey,Value> stagingContextWriter;

    @BeforeEach
    public void setup() throws Exception {
        Configuration conf = new Configuration();
        conf.setInt(AbstractContextWriter.CONTEXT_WRITER_MAX_CACHE_SIZE, 4);
        conf.set(INITIALIZERS, NonemptyVisibilityConstraint.Initializer.class.getName());
        conf.set(NonemptyVisibilityConstraint.Initializer.TABLE_CONFIG, "eventTable");

        bulkContext = new StandaloneTaskAttemptContext<>(conf, null);
        liveContext = new StandaloneTaskAttemptContext<>(conf, null);

        bulkContextWriter = new BulkContextWriter();
        bulkContextWriter.setup(conf, false);

        liveContextWriter = new LiveContextWriter();
        liveContextWriter.setup(conf, false);

        streamingBulkContextWriter = new StreamingBulkContextWriter();
        streamingBulkContextWriter.setup(conf, false);

        streamingLiveContextWriter = new StreamingLiveContextWriter();
        streamingLiveContextWriter.setup(conf, false);

        stagingContextWriter = new EventStagingContextWriter<>(new StreamingBulkContextWriter());
        stagingContextWriter.setup(conf, false);
    }

    @Test
    public void shouldFailBulkIngestOnConstraintViolation() throws Exception {
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> bulkContextWriter.write(badKey, value, bulkContext));
    }

    @Test
    public void shouldFailBulkIngestOnConstraintViolationDuringMultiWrite() throws Exception {
        Multimap<BulkIngestKey,Value> pairs = TreeMultimap.create();
        pairs.put(badKey, value);

        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> bulkContextWriter.write(pairs, bulkContext));
    }

    @Test
    public void shouldPassBulkIngestOnConstraintSatisfied() throws Exception {
        bulkContextWriter.write(goodKey, value, bulkContext);
    }

    @Test
    public void shouldPassBulkIngestOnNonconfiguredTables() throws Exception {
        bulkContextWriter.write(indexBadKey, value, bulkContext);
    }

    @Test
    public void shouldFailLiveIngestOnConstraintViolation() throws Exception {
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> liveContextWriter.write(badKey, value, liveContext));
    }

    @Test
    public void shouldFailLiveIngestOnConstraintViolationDuringMultiWrite() throws Exception {
        Multimap<BulkIngestKey,Value> pairs = TreeMultimap.create();
        pairs.put(badKey, value);

        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> liveContextWriter.write(pairs, liveContext));
    }

    @Test
    public void shouldPassLiveIngestOnConstraintSatisfied() throws Exception {
        liveContextWriter.write(goodKey, value, liveContext);
    }

    @Test
    public void shouldPassLiveIngestOnNonconfiguredTables() throws Exception {
        liveContextWriter.write(indexBadKey, value, liveContext);
    }

    @Test
    public void shouldFailStreamingBulkIngestOnConstraintViolation() throws Exception {
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> streamingBulkContextWriter.write(badKey, value, bulkContext));
    }

    @Test
    public void shouldFailStreamingLiveIngestOnConstraintViolation() throws Exception {
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> streamingLiveContextWriter.write(badKey, value, liveContext));
    }

    @Test
    public void shouldFailStagingWriterOnConstraintViolation() throws Exception {
        assertThrows(ConstraintChecker.ConstraintViolationException.class, () -> stagingContextWriter.write(badKey, value, bulkContext));
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldAllowBypassWhenCheckConstraintsDisabled() throws Exception {
        TaskInputOutputContext<?,?,BulkIngestKey,Value> mockCtx = Mockito.mock(TaskInputOutputContext.class);
        StreamingBulkContextWriter unchecked = new StreamingBulkContextWriter();
        unchecked.setup(bulkContext.getConfiguration(), false, false);
        unchecked.write(badKey, value, mockCtx);
        Mockito.verify(mockCtx).write(badKey, value);
    }

    @Test
    @SuppressWarnings("unchecked")
    public void shouldPassStreamingBulkAndLiveOnConstraintSatisfied() throws Exception {
        TaskInputOutputContext<?,?,BulkIngestKey,Value> mockBulkCtx = Mockito.mock(TaskInputOutputContext.class);
        streamingBulkContextWriter.write(goodKey, value, mockBulkCtx);
        streamingBulkContextWriter.write(indexBadKey, value, mockBulkCtx);
        Mockito.verify(mockBulkCtx).write(goodKey, value);
        Mockito.verify(mockBulkCtx).write(indexBadKey, value);

        TaskInputOutputContext<?,?,Text,Mutation> mockLiveCtx = Mockito.mock(TaskInputOutputContext.class);
        streamingLiveContextWriter.write(goodKey, value, mockLiveCtx);
        streamingLiveContextWriter.write(indexBadKey, value, mockLiveCtx);
        Mockito.verify(mockLiveCtx, Mockito.times(2)).write(Mockito.any(Text.class), Mockito.any(Mutation.class));
    }
}
