package datawave.iterators;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;
import java.util.TreeMap;
import java.util.stream.Stream;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.apache.accumulo.core.iterators.IteratorUtil.IteratorScope;
import org.apache.accumulo.core.iterators.SortedKeyValueIterator;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import datawave.ingest.protobuf.Uid;
import datawave.ingest.table.aggregator.GlobalIndexUidAggregator;

class ScopedAggregatorOptionsTest {
    private static Stream<Arguments> iteratorCases() {
        return Stream.of("*", "DEFAULT")
                        .flatMap(alias -> Stream.of(Arguments.of(IteratorScope.minc, false, alias), Arguments.of(IteratorScope.majc, false, alias),
                                        Arguments.of(IteratorScope.majc, true, alias), Arguments.of(IteratorScope.scan, false, alias)));
    }

    @ParameterizedTest
    @MethodSource("iteratorCases")
    void coreTableIteratorAndCopiesApplyFieldLimits(IteratorScope scope, boolean full, String alias) throws Exception {
        IteratorEnvironment env = environment(scope, full);
        String aggregator = GlobalIndexUidAggregator.class.getName();
        Map<String,String> options = Map.of(alias, aggregator, "options." + alias + ".maxUids", "0", "UUID", aggregator, "options.UUID.maxUids", "2");
        TreeMap<Key,Value> input = new TreeMap<>();
        Map<String,Integer> counts = Map.of("row1", 2, "row2", 3, "row3", 1);
        for (Entry<String,Integer> row : counts.entrySet()) {
            int count = row.getValue();
            for (int uid = 0; uid < count; uid++) {
                input.put(new Key(row.getKey(), "UUID", "shard", uid + 1), uid("uid" + uid));
            }
            input.put(new Key(row.getKey(), "OTHER", "shard", 1), uid("other"));
        }
        PropogatingIterator iterator = new TotalAggregatingIterator();
        iterator.init(source(input), options, env);
        for (PropogatingIterator copy : new PropogatingIterator[] {iterator, iterator.deepCopy(env)}) {
            copy.seek(new Range(), Collections.emptyList(), false);
            int results = 0;
            while (copy.hasTop()) {
                Key key = copy.getTopKey();
                Uid.List value = Uid.List.parseFrom(copy.getTopValue().get());
                boolean uuid = key.getColumnFamily().toString().equals("UUID");
                int count = uuid ? counts.get(key.getRow().toString()) : 1;
                boolean ignore = !uuid || count > 2;
                assertEquals(count, value.getCOUNT());
                assertEquals(ignore, value.getIGNORE());
                assertEquals(ignore ? 0 : count, value.getUIDCount());
                copy.next();
                results++;
            }
            assertEquals(6, results);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "invalid", "2147483648"})
    void coreTableIteratorRejectsInvalidLimits(String limit) {
        Map<String,String> options = Map.of("*", GlobalIndexUidAggregator.class.getName(), "options.*.maxUids", limit);
        assertThrows(IllegalArgumentException.class, () -> new TotalAggregatingIterator().init(null, options, environment(IteratorScope.minc, false)));
    }

    @ParameterizedTest
    @ValueSource(strings = {"*", "DEFAULT"})
    void reinitializationRemovesOldLimitsAndMappingsFromIteratorCopies(String alias) throws Exception {
        IteratorEnvironment env = environment(IteratorScope.minc, false);
        String aggregator = GlobalIndexUidAggregator.class.getName();
        TreeMap<Key,Value> input = new TreeMap<>();
        for (String field : new String[] {"UUID", "OTHER"}) {
            input.put(new Key("row", field, "shard", 2), uid("a"));
            input.put(new Key("row", field, "shard", 1), uid("b"));
        }
        PropogatingIterator iterator = new TotalAggregatingIterator();
        iterator.init(source(input), Map.of(alias, aggregator, "options." + alias + ".maxUids", "0", "UUID", aggregator, "options.UUID.maxUids", "0"), env);
        iterator.seek(new Range(), Collections.emptyList(), false);
        assertTrue(Uid.List.parseFrom(iterator.getTopValue().get()).getIGNORE());

        iterator.init(source(input), Map.of("UUID", aggregator), env);
        for (PropogatingIterator copy : new PropogatingIterator[] {iterator, iterator.deepCopy(env)}) {
            copy.seek(new Range(), Collections.emptyList(), false);
            int results = 0;
            while (copy.hasTop()) {
                Uid.List value = Uid.List.parseFrom(copy.getTopValue().get());
                int count = copy.getTopKey().getColumnFamily().toString().equals("UUID") ? 2 : 1;
                assertFalse(value.getIGNORE());
                assertEquals(count, value.getCOUNT());
                assertEquals(count, value.getUIDCount());
                copy.next();
                results++;
            }
            assertEquals(3, results);
        }
    }

    private static IteratorEnvironment environment(IteratorScope scope, boolean full) {
        IteratorEnvironment env = mock(IteratorEnvironment.class);
        when(env.getIteratorScope()).thenReturn(scope);
        when(env.isFullMajorCompaction()).thenReturn(full);
        return env;
    }

    private static Value uid(String uid) {
        return new Value(Uid.List.newBuilder().setIGNORE(false).setCOUNT(1).addUID(uid).build().toByteArray());
    }

    @SuppressWarnings("unchecked")
    private static SortedKeyValueIterator<Key,Value> source(TreeMap<Key,Value> input) throws Exception {
        SortedKeyValueIterator<Key,Value> source = mock(SortedKeyValueIterator.class);
        class Cursor {
            Iterator<Entry<Key,Value>> entries;
            Entry<Key,Value> top;

            void next() {
                top = entries.hasNext() ? entries.next() : null;
            }
        }
        Cursor cursor = new Cursor();
        when(source.hasTop()).thenAnswer(invocation -> cursor.top != null);
        when(source.getTopKey()).thenAnswer(invocation -> cursor.top.getKey());
        when(source.getTopValue()).thenAnswer(invocation -> cursor.top.getValue());
        when(source.deepCopy(any(IteratorEnvironment.class))).thenAnswer(invocation -> source(input));
        doAnswer(invocation -> {
            Range range = invocation.getArgument(0);
            cursor.entries = input.entrySet().stream().filter(entry -> range.contains(entry.getKey())).iterator();
            cursor.next();
            return null;
        }).when(source).seek(any(Range.class), anyCollection(), anyBoolean());
        doAnswer(invocation -> {
            cursor.next();
            return null;
        }).when(source).next();
        return source;
    }
}
