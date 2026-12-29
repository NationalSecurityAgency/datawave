package datawave.ingest.mapreduce.job.reindex;

import static datawave.ingest.mapreduce.job.reindex.ShardReindexJob.FI_END;
import static datawave.ingest.mapreduce.job.reindex.ShardReindexJob.FI_START;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.ignoreStubs;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockingDetails;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.io.IOException;
import java.text.ParseException;
import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.ingest.mapreduce.EventMapper;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyAggregatingReducer;
import datawave.ingest.mapreduce.job.reduce.BulkIngestKeyDedupeCombiner;
import datawave.ingest.mapreduce.job.util.AccumuloUtil;
import datawave.ingest.mapreduce.job.writer.AbstractCrossEventCombiningContextWriter;
import datawave.ingest.mapreduce.job.writer.BulkContextWriter;
import datawave.ingest.mapreduce.job.writer.ContextWriter;
import datawave.ingest.mapreduce.job.writer.DedupeContextWriter;
import datawave.ingest.mapreduce.job.writer.InlineCombiningContextWriter;
import datawave.ingest.mapreduce.job.writer.SpillingSortedContextWriter;
import datawave.ingest.mapreduce.job.writer.StreamingBulkContextWriter;
import datawave.ingest.mapreduce.job.writer.TableCachingContextWriter;
import datawave.ingest.mapreduce.job.writer.TieredSpillingSortedContextWriter;
import datawave.util.accumulo.RFileUtil;

public class ShardReindexJobTest {

    private AccumuloUtil accumuloUtil;
    private RFileUtil rFileUtil;

    @BeforeEach
    public void setup() {
        accumuloUtil = mock(AccumuloUtil.class);
        rFileUtil = mock(RFileUtil.class);
    }

    private Collection<Range> buildRanges(String row, int shards) {
        List<Range> ranges = new ArrayList<>();
        for (int i = 0; i < shards; i++) {
            Text shardRow = new Text(row + "_" + i);
            ranges.add(new Range(new Key(shardRow, FI_START), true, new Key(shardRow, FI_END), true));
        }

        return ranges;
    }

    private void verifyRanges(Collection<Range> ranges, Collection<Range> expected) {
        Iterator<Range> rangeIterator = ranges.iterator();
        for (Range expectedRange : expected) {
            assertTrue(rangeIterator.hasNext());
            assertEquals(expectedRange, rangeIterator.next());
        }

        assertFalse(rangeIterator.hasNext());
    }

    @Test
    public void oneDayRange_test() throws ParseException {

        Collection<Range> ranges = ShardReindexJob.buildFiRanges("20230925", "20230925", 5);

        List<Range> expected = new ArrayList<>();
        expected.addAll(buildRanges("20230925", 5));

        verifyRanges(ranges, expected);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void twoDayRange_test() throws ParseException {

        Collection<Range> ranges = ShardReindexJob.buildFiRanges("20230925", "20230926", 5);

        List<Range> expected = new ArrayList<>();
        expected.addAll(buildRanges("20230925", 5));
        expected.addAll(buildRanges("20230926", 5));

        verifyRanges(ranges, expected);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void oneWeekRange_test() throws ParseException {

        Collection<Range> ranges = ShardReindexJob.buildFiRanges("20230901", "20230907", 5);

        List<Range> expected = new ArrayList<>();
        expected.addAll(buildRanges("20230901", 5));
        expected.addAll(buildRanges("20230902", 5));
        expected.addAll(buildRanges("20230903", 5));
        expected.addAll(buildRanges("20230904", 5));
        expected.addAll(buildRanges("20230905", 5));
        expected.addAll(buildRanges("20230906", 5));
        expected.addAll(buildRanges("20230907", 5));

        verifyRanges(ranges, expected);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void monthRollover_test() throws ParseException {

        Collection<Range> ranges = ShardReindexJob.buildFiRanges("20230831", "20230901", 5);

        List<Range> expected = new ArrayList<>();
        expected.addAll(buildRanges("20230831", 5));
        expected.addAll(buildRanges("20230901", 5));

        verifyRanges(ranges, expected);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void singleSplit_test() throws ParseException {

        Collection<Range> ranges = ShardReindexJob.buildFiRanges("20230831", "20230831", 1);

        List<Range> expected = new ArrayList<>();
        expected.addAll(buildRanges("20230831", 1));

        verifyRanges(ranges, expected);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void noInputFiles_noDates_test() {
        // TODO
    }

    @Test
    public void buildSplittableRanges_noTableTest() throws Throwable {
        AccumuloUtil accumuloUtil = mock(AccumuloUtil.class);
        RFileUtil rFileUtil = mock(RFileUtil.class);

        doThrow(new RuntimeException("some error", new AccumuloException("table not found"))).when(accumuloUtil).getFilesFromMetadataBySplit("myShardTable",
                        "20241121", "20241122");

        assertThrows(AccumuloException.class, () -> {
            try {
                ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable", "20241121",
                                "20241122");
            } catch (RuntimeException e) {
                throw e.getCause();
            }
        });

        verify(accumuloUtil, times(1)).getFilesFromMetadataBySplit("myShardTable", "20241121", "20241122");

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplittableRanges_noFilesTest() throws Throwable {
        AccumuloUtil accumuloUtil = mock(AccumuloUtil.class);
        RFileUtil rFileUtil = mock(RFileUtil.class);

        doReturn(Collections.emptyList()).when(accumuloUtil).getFilesFromMetadataBySplit("myShardTable", "20241121", "20241122");

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122");

        verify(accumuloUtil, times(1)).getFilesFromMetadataBySplit("myShardTable", "20241121", "20241122");

        assertTrue(ranges.size() == 0);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    private void expectSplittableRangeSetup(Range result) throws AccumuloException, IOException {
        List<Map.Entry<String,List<String>>> results = new ArrayList<>();
        results.add(new AbstractMap.SimpleImmutableEntry<>("20241121", Collections.singletonList("/some/path/to/an/rfile")));

        doReturn(results).when(accumuloUtil).getFilesFromMetadataBySplit("myShardTable", "20241121", "20241122");
        doReturn(Collections.singletonList(result)).when(rFileUtil).getRangeSplits(Collections.singletonList("/some/path/to/an/rfile"), new Key("20241121"),
                        new Key("20241121", "" + '\uFFFF', "" + '\uFFFF'), -1, Function.identity());
    }

    @Test
    public void buildSplittableRanges_singleSplitTest() throws Throwable {
        Range splitRange = new Range();
        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122");

        assertTrue(ranges.size() == 1);

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_sameStartEndTest() {

        assertThrows(IllegalArgumentException.class, () -> ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1,
                        ShardReindexMapper.BatchMode.NONE, "myShardTable", "20241121", "20241121"));

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_excludeFiTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121"), true, new Key("20241121", "fi" + '\u0000'), false);
        Range expected2 = new Range(new Key("20241121", "fi" + '\u0001'), true, new Key("20241121" + '\u0000'), false);

        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122", true, false, false, Collections.emptyList(), Collections.emptyList());

        assertEquals(2, ranges.size());
        Iterator<Range> itr = ranges.iterator();
        assertEquals(expected1, itr.next());
        assertEquals(expected2, itr.next());

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_excludeTfTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121"), true, new Key("20241121", "tf"), false);
        Range expected2 = new Range(new Key("20241121", "tf" + '\u0000'), true, new Key("20241121" + '\u0000'), false);

        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122", false, true, false, Collections.emptyList(), Collections.emptyList());

        assertEquals(2, ranges.size());
        Iterator<Range> itr = ranges.iterator();
        assertEquals(expected1, itr.next());
        assertEquals(expected2, itr.next());

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_excludeDTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121"), true, new Key("20241121", "d"), false);
        Range expected2 = new Range(new Key("20241121", "d" + '\u0000'), true, new Key("20241121" + '\u0000'), false);

        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122", false, false, true, Collections.emptyList(), Collections.emptyList());

        assertEquals(2, ranges.size());
        Iterator<Range> itr = ranges.iterator();
        assertEquals(expected1, itr.next());
        assertEquals(expected2, itr.next());

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_excludeDataTypesTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121"), true, new Key("20241121", "sample" + '\u0000'), false);
        Range expected2 = new Range(new Key("20241121", "sample" + '\u0001'), true, new Key("20241121" + '\u0000'), false);

        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122", false, false, false, Collections.emptyList(), Collections.singletonList("sample"));

        assertEquals(2, ranges.size());
        Iterator<Range> itr = ranges.iterator();
        assertEquals(expected1, itr.next());
        assertEquals(expected2, itr.next());

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_mixedDataTypesTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121"), true, new Key("20241121", "sample" + '\u0000'), false);
        Range expected2 = new Range(new Key("20241121", "sample" + '\u0001'), true, new Key("20241121" + '\u0000'), false);

        expectSplittableRangeSetup(splitRange);

        assertThrows(IllegalArgumentException.class,
                        () -> ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                                        "20241121", "20241122", false, false, false, Collections.singletonList("sample2"),
                                        Collections.singletonList("sample")));
    }

    @Test
    public void buildSplitRanges_includeDataTypesTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121", "sample" + '\u0000'), true, new Key("20241121", "sample" + '\u0001'), false);

        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122", true, true, true, Collections.singletonList("sample"), Collections.emptyList());

        // dataType only
        assertEquals(1, ranges.size());
        Iterator<Range> itr = ranges.iterator();
        assertEquals(expected1, itr.next());

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void buildSplitRanges_includeDataTypesWithoutExcludesTest() throws AccumuloException, IOException {
        Range splitRange = new Range("20241121", true, "20241121" + '\u0000', false);
        Range expected1 = new Range(new Key("20241121", "d"), true, new Key("20241121", "d" + '\u0000'), false);
        Range expected2 = new Range(new Key("20241121", "fi" + '\u0000'), true, new Key("20241121", "fi" + '\u0001'), false);
        Range expected3 = new Range(new Key("20241121", "sample" + '\u0000'), true, new Key("20241121", "sample" + '\u0001'), false);
        Range expected4 = new Range(new Key("20241121", "tf"), true, new Key("20241121", "tf" + '\u0000'), false);

        expectSplittableRangeSetup(splitRange);

        Collection<Range> ranges = ShardReindexJob.buildSplittableRanges(accumuloUtil, rFileUtil, 1, -1, ShardReindexMapper.BatchMode.NONE, "myShardTable",
                        "20241121", "20241122", false, false, false, Collections.singletonList("sample"), Collections.emptyList());

        // sort so the order is predictable
        List<Range> sorted = new ArrayList<>(ranges);
        Collections.sort(sorted);

        // fi, tf, d, dataType only
        assertEquals(4, sorted.size());
        Iterator<Range> itr = sorted.iterator();
        assertEquals(expected1, itr.next());
        assertEquals(expected2, itr.next());
        assertEquals(expected3, itr.next());
        assertEquals(expected4, itr.next());

        if (accumuloUtil != null && mockingDetails(accumuloUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(accumuloUtil));
        }
        if (rFileUtil != null && mockingDetails(rFileUtil).isMock()) {
            verifyNoMoreInteractions(ignoreStubs(rFileUtil));
        }
    }

    @Test
    public void applyExclusions_noExclusionsTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241122" + "\u0000"), false);
        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), Collections.emptyList());

        assertTrue(ranges.size() == 1);
        assertTrue(ranges.get(0) == orig);
    }

    // exclude out of the center of a range
    @Test
    public void applyExclusions_singleRangeSplitTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241122" + "\u0000"), false);
        Range exclude = new Range(new Key("20241122", "a" + '\u0000'), true, new Key("20241122", "a" + '\u0001'), false);
        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), Collections.singletonList(exclude));

        assertTrue(ranges.size() == 2);

        // verify the exclusion was totally removed
        for (Range range : ranges) {
            assertNull(range.clip(exclude, true));
        }

        verifyExclude(orig, ranges.get(0), ranges.get(1), exclude);

        // verify the begin and end remain the same
        assertTrue(orig.getStartKey().equals(ranges.get(0).getStartKey()));
        assertEquals(orig.isStartKeyInclusive(), ranges.get(0).isStartKeyInclusive());
        assertTrue(orig.getEndKey().equals(ranges.get(1).getEndKey()));
        assertEquals(orig.isEndKeyInclusive(), ranges.get(1).isEndKeyInclusive());
    }

    // exclude an entire range
    @Test
    public void applyExclusions_wholeRangeTest() {
        Range orig = new Range(new Key("20241122", "ab"), true, new Key("20241122", "az"), false);
        Range exclude = new Range(new Key("20241122", "a"), true, new Key("20241122", "a" + '\uFFFF'), false);
        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), Collections.singletonList(exclude));

        assertTrue(ranges.isEmpty());
    }

    // exclude one range, no impact to the other
    @Test
    public void applyExclusions_wholeRangeMixedTest() {
        Range orig1 = new Range(new Key("20241122", "ab"), true, new Key("20241122", "az"), false);
        Range orig2 = new Range(new Key("20241122", "1"), true, new Key("20241122", "2"), false);
        Range exclude = new Range(new Key("20241122", "a"), true, new Key("20241122", "a" + '\uFFFF'), false);
        List<Range> ranges = ShardReindexJob.applyExclusions(List.of(orig1, orig2), Collections.singletonList(exclude));

        assertFalse(ranges.isEmpty());
        assertEquals(1, ranges.size());
        assertEquals(orig2, ranges.get(0));
    }

    // test trim leading edge
    @Test
    public void applyExclusions_trimLeadingEdgeTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241123"), false);
        Range exclude1 = new Range(new Key("20241122"), true, new Key("20241122", "a" + '\uFFFF'), false);
        Range expected = new Range(new Key("20241122", "a" + '\uFFFF'), true, new Key("20241123"), false);

        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), List.of(exclude1));

        assertFalse(ranges.isEmpty());
        assertEquals(1, ranges.size());
        assertEquals(expected, ranges.get(0));
    }

    // test trim leading edge without inclusion, actually creates a split
    @Test
    public void applyExclusions_trimLeadingInclusiveHoleTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241123"), false);
        Range exclude1 = new Range(new Key("20241122"), false, new Key("20241122", "a" + '\uFFFF'), false);
        Range expected = new Range(new Key("20241122", "a" + '\uFFFF'), true, new Key("20241123"), false);
        Range expectedHole = new Range(new Key("20241122"), true, new Key("20241122"), true);
        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), List.of(exclude1));

        assertFalse(ranges.isEmpty());
        assertEquals(2, ranges.size());
        assertEquals(expectedHole, ranges.get(0));
        assertEquals(expected, ranges.get(1));
    }

    // test trim trailing edge
    @Test
    public void applyExclusions_trimTrailingEdgeTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241123"), false);
        Range exclude2 = new Range(new Key("20241122", "z"), true, new Key("20241123"), true);
        Range expected = new Range(new Key("20241122"), true, new Key("20241122", "z"), false);

        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), List.of(exclude2));

        assertFalse(ranges.isEmpty());
        assertEquals(1, ranges.size());
        assertEquals(expected, ranges.get(0));
    }

    // test trim trailing edge
    @Test
    public void applyExclusions_trimTrailingEdgeInclusiveHoleTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241123"), true);
        Range exclude2 = new Range(new Key("20241122", "z"), true, new Key("20241123"), false);

        Range expected = new Range(new Key("20241122"), true, new Key("20241122", "z"), false);
        Range expectedHole = new Range(new Key("20241123"), true, new Key("20241123"), true);

        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), List.of(exclude2));

        assertFalse(ranges.isEmpty());
        assertEquals(2, ranges.size());
        assertEquals(expected, ranges.get(0));
        assertEquals(expectedHole, ranges.get(1));
    }

    // trim both sides of a range
    @Test
    public void applyExclusions_trimEdgesTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241123"), false);
        Range exclude1 = new Range(new Key("20241122"), true, new Key("20241122", "a" + '\uFFFF'), false);
        Range exclude2 = new Range(new Key("20241122", "z"), true, new Key("20241123"), true);
        Range expected = new Range(new Key("20241122", "a" + '\uFFFF'), true, new Key("20241122", "z"), false);

        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), List.of(exclude1, exclude2));

        assertFalse(ranges.isEmpty());
        assertEquals(1, ranges.size());
        assertEquals(expected, ranges.get(0));
    }

    // slice the range multiple times
    @Test
    public void applyExclusions_doubleRangeSplitTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241122" + "\u0000"), false);
        Range exclude1 = new Range(new Key("20241122", "a" + '\u0000'), true, new Key("20241122", "a" + '\u0001'), false);
        Range exclude2 = new Range(new Key("20241122", "c" + '\u0000'), true, new Key("20241122", "c" + '\u0001'), false);
        List<Range> ranges = ShardReindexJob.applyExclusions(Collections.singletonList(orig), List.of(exclude1, exclude2));

        assertTrue(ranges.size() == 3);

        // verify the exclusion was totally removed
        for (Range range : ranges) {
            for (Range exclude : List.of(exclude1, exclude2)) {
                assertNull(range.clip(exclude, true));
            }
        }

        verifyExclude(orig, ranges.get(0), ranges.get(1), exclude1);
        verifyExclude(orig, ranges.get(1), ranges.get(2), exclude2);

        // verify the begin and end remain the same
        assertTrue(orig.getStartKey().equals(ranges.get(0).getStartKey()));
        assertEquals(orig.isStartKeyInclusive(), ranges.get(0).isStartKeyInclusive());
        assertTrue(orig.getEndKey().equals(ranges.get(2).getEndKey()));
        assertEquals(orig.isEndKeyInclusive(), ranges.get(2).isEndKeyInclusive());
    }

    @Test
    public void applyInclusions_missTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241122" + '\u0000'), false);
        Range include = new Range(new Key("20241123"), true, new Key("20241123"), false);
        List<Range> ranges = ShardReindexJob.applyInclusions(Collections.singletonList(orig), Collections.singletonList(include));

        assertTrue(ranges.isEmpty());
    }

    @Test
    public void applyInclusions_multiMissBoundaryTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241122" + '\u0000'), false);
        Range include1 = new Range(new Key("20241122" + "\u0000"), true, new Key("20241123"), false);
        Range include2 = new Range(new Key("20241121"), true, new Key("20241122"), false);
        List<Range> ranges = ShardReindexJob.applyInclusions(Collections.singletonList(orig), List.of(include1, include2));

        assertTrue(ranges.isEmpty());
    }

    @Test
    public void applyInclusions_partialTest() {
        Range orig = new Range(new Key("20241122"), true, new Key("20241122" + '\u0000'), false);
        Range include1 = new Range(new Key("20241122", "a"), true, new Key("20241123"), false);
        Range expected = new Range(new Key("20241122", "a"), true, new Key("20241122" + '\u0000'), false);
        List<Range> ranges = ShardReindexJob.applyInclusions(Collections.singletonList(orig), List.of(include1));

        assertFalse(ranges.isEmpty());
        assertEquals(expected, ranges.get(0));
    }

    private void verifyExclude(Range orig, Range new1, Range new2, Range exclude) {
        // verify the hole
        assertFalse(new1.isEndKeyInclusive());
        assertTrue(new1.getEndKey().equals(exclude.getStartKey()));

        assertTrue(new2.isStartKeyInclusive());
        assertTrue(new2.getStartKey().equals(exclude.getEndKey()));
    }

    @Test
    public void configureContextWriters_tieredModeTests() throws Exception {
        // reducers > 0 with combiner: no MR combiner property collision
        Job j1 = Job.getInstance(new Configuration(false));
        ShardReindexJob.configureContextWriters(j1, true, 4, "/work");
        Configuration c1 = j1.getConfiguration();
        assertEquals(InlineCombiningContextWriter.class, c1.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(StreamingBulkContextWriter.class, c1.getClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(BulkIngestKeyDedupeCombiner.class, j1.getCombinerClass());
        assertEquals(StreamingBulkContextWriter.class, c1.getClass(BulkIngestKeyDedupeCombiner.CONTEXT_WRITER_CLASS, null));
        assertEquals(StreamingBulkContextWriter.class, c1.getClass(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CLASS, null));

        // reducers == 0 with combiner: uses TieredSpillingSortedContextWriter + fixed cache suffix & table names
        Job j2 = Job.getInstance(new Configuration(false));
        ShardReindexJob.configureContextWriters(j2, true, 0, "/work0");
        Configuration c2 = j2.getConfiguration();
        assertEquals(InlineCombiningContextWriter.class, c2.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(TieredSpillingSortedContextWriter.class, c2.getClass(InlineCombiningContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals("/work0", c2.get(TieredSpillingSortedContextWriter.WORK_DIR));
        assertEquals(10000, c2.getInt("shard" + AbstractCrossEventCombiningContextWriter.TABLES_TO_CACHE_SUFFIX, -1));
        assertEquals(10000, c2.getInt("shardIndex" + AbstractCrossEventCombiningContextWriter.TABLES_TO_CACHE_SUFFIX, -1));
        assertEquals(10000, c2.getInt("shardReverseIndex" + AbstractCrossEventCombiningContextWriter.TABLES_TO_CACHE_SUFFIX, -1));
        assertNull(j2.getCombinerClass());

        // reducers == 0 without combiner
        Job j3 = Job.getInstance(new Configuration(false));
        ShardReindexJob.configureContextWriters(j3, false, 0, "/work0");
        assertEquals(TieredSpillingSortedContextWriter.class, j3.getConfiguration().getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void configureContextWriters_legacyFallbackTest() throws Exception {
        Configuration base = new Configuration(false);
        base.setBoolean(ContextWriter.LEGACY_CONTEXT_WRITERS, true);
        Job j = Job.getInstance(base);
        ShardReindexJob.configureContextWriters(j, true, 0, "/workLegacy");
        Configuration c = j.getConfiguration();
        assertEquals(DedupeContextWriter.class, c.getClass(EventMapper.CONTEXT_WRITER_CLASS, null));
        assertEquals(TableCachingContextWriter.class, c.getClass(DedupeContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(SpillingSortedContextWriter.class, c.getClass(TableCachingContextWriter.CONTEXT_WRITER_CLASS, null));
        assertEquals(BulkContextWriter.class, c.getClass(BulkIngestKeyAggregatingReducer.CONTEXT_WRITER_CLASS, null));
    }
}
