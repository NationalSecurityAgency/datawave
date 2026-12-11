package datawave.ingest.mapreduce.job.reduce;

import static datawave.ingest.mapreduce.job.TableConfigurationUtil.ITERATOR_CLASS_MARKER;
import static datawave.ingest.mapreduce.job.TableConfigurationUtil.JOB_OUTPUT_TABLE_NAMES;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.Combiner;
import org.apache.accumulo.core.iteratorsImpl.conf.ColumnSet;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;

import datawave.ingest.mapreduce.job.TableConfigurationUtil;
import datawave.ingest.mapreduce.job.reduce.AggregatingReducer.CustomColumnToClassMapping;
import datawave.ingest.mapreduce.job.reduce.AggregatingReducer.TableAggregatorConfig;

public class AggregatingReducerTest {
    private static final Text TABLE = new Text("table1");

    // keys covering a column family + qualifier match, column family matches, the literal '*' family, and misses
    private static final List<Key> KEYS = List.of(new Key("row", "fam1", "qual1"), new Key("row", "fam1", "qual2"), new Key("row", "fam3", "qual"),
                    new Key("row", "fam2", "qual"), new Key("row", "*", "qual"), new Key("row", "", ""));

    private CustomColumnToClassMapping columnToClassMapping;
    private Map<String,String> optMap;
    private Map<String,Entry<Map<String,String>,String>> columnMap;
    private Set<String> tables = ImmutableSet.of("table1", "table2", "table3");
    private Configuration conf;
    TableConfigurationUtil tcu;
    Map<String,String> confMap;

    public AggregatingReducerTest() {

    }

    @BeforeEach
    public void setup() {
        columnMap = new HashMap();
        optMap = new HashMap();
        confMap = new HashMap();
    }

    private void setupOptMap() {
        optMap.put("fam1:qual1", AggregatingReducerTest.testCombiner1.class.getName());
        optMap.put("*", AggregatingReducerTest.testCombiner2.class.getName());
        optMap.put("fam3", AggregatingReducerTest.testCombiner3.class.getName());
    }

    private void setupColumnMap() {
        optMap.put("columns", "fam1:qual1,fam3");

        columnMap.put("fam1:qual1", Maps.immutableEntry(optMap, AggregatingReducerTest.testCombiner.class.getName()));
        columnMap.put("fam3", Maps.immutableEntry(optMap, AggregatingReducerTest.testCombiner1.class.getName()));
        columnMap.put("*", Maps.immutableEntry(optMap, AggregatingReducerTest.testCombiner2.class.getName()));
    }

    private void setupMocks() throws Exception {
        conf = new Configuration(false);
        conf.setStrings(JOB_OUTPUT_TABLE_NAMES, tables.toArray(new String[0]));

        tcu = Mockito.mock(TableConfigurationUtil.class);
    }

    @Test
    public void testColumnToClassMappingOptMap() {
        setupOptMap();
        columnToClassMapping = new CustomColumnToClassMapping(1, optMap);

        assertEquals("testCombiner1", this.columnToClassMapping.getObject(new Key("", "fam1", "qual1")).toString());
        assertEquals("testCombiner2", this.columnToClassMapping.getObject(new Key("", "fam2", "qual2")).toString());
        assertEquals("testCombiner3", this.columnToClassMapping.getObject(new Key("", "fam3")).toString());
        assertEquals("testCombiner2", this.columnToClassMapping.getObject(new Key("", "fam2")).toString());
    }

    @Test
    public void testColumnToClassMappingOptMapPriorityComparison() {
        setupOptMap();

        CustomColumnToClassMapping columnToClassMapping1 = new CustomColumnToClassMapping(1, optMap);
        CustomColumnToClassMapping columnToClassMapping2 = new CustomColumnToClassMapping(2, optMap);
        CustomColumnToClassMapping columnToClassMapping3 = new CustomColumnToClassMapping(1, optMap);

        assertEquals(-1L, (long) columnToClassMapping1.compareTo(columnToClassMapping2));
        assertEquals(1L, (long) columnToClassMapping2.compareTo(columnToClassMapping1));
        assertEquals(0L, (long) columnToClassMapping1.compareTo(columnToClassMapping3));
    }

    @Test
    public void testColumnToClassMappingOptMapInstantiationException() {
        optMap.put("fam4", "testCombiner4");
        assertThrows(RuntimeException.class, () -> new CustomColumnToClassMapping(1, optMap));
    }

    @Test
    public void testColumnToClassMappingColMap() {
        setupOptMap();
        setupColumnMap();

        columnToClassMapping = new CustomColumnToClassMapping(columnMap, 1);

        assertEquals("testCombiner", this.columnToClassMapping.getObject(new Key("", "fam1", "qual1")).toString());
        assertEquals("testCombiner1", this.columnToClassMapping.getObject(new Key("", "fam3")).toString());
        assertEquals("testCombiner2", this.columnToClassMapping.getObject(new Key("", "fam2")).toString());
    }

    @Test
    public void testColumnToClassMappingColMapPriorityComparison() {
        setupColumnMap();

        CustomColumnToClassMapping columnToClassMapping1 = new CustomColumnToClassMapping(columnMap, 1);
        CustomColumnToClassMapping columnToClassMapping2 = new CustomColumnToClassMapping(columnMap, 2);
        CustomColumnToClassMapping columnToClassMapping3 = new CustomColumnToClassMapping(columnMap, 1);

        assertEquals(-1L, (long) columnToClassMapping1.compareTo(columnToClassMapping2));
        assertEquals(1L, (long) columnToClassMapping2.compareTo(columnToClassMapping1));
        assertEquals(0L, (long) columnToClassMapping1.compareTo(columnToClassMapping3));
    }

    @Test
    public void testColumnToClassMappingColMapInstantiationException() {
        optMap.put("fam4", "testCombiner4");
        columnMap.put("fam3", Maps.immutableEntry(optMap, AggregatingReducerTest.testCombiner1.class.getName()));
        assertThrows(IllegalArgumentException.class, () -> new CustomColumnToClassMapping(columnMap, 1));
    }

    @Test
    public void testConfigureAggregators() throws Exception {
        Map<String,String> optMap;

        Map<Integer,Map<String,String>> table1AggregatorMap = new HashMap<>();
        optMap = Collections.singletonMap("fam1:qual1", "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner1");
        table1AggregatorMap.put(1, optMap);
        optMap = Collections.singletonMap("fam1:qual1", "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner2");
        table1AggregatorMap.put(2, optMap);

        Map<Integer,Map<String,String>> table2AggregatorMap = new HashMap<>();
        optMap = new HashMap<>();
        optMap.put("fam1:qual1", "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner3");
        optMap.put("fam2:qual2", "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner1");
        table2AggregatorMap.put(1, optMap);
        optMap = Collections.singletonMap("fam1:qual1", "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner");
        table2AggregatorMap.put(2, optMap);

        setupMocks();
        Mockito.when(tcu.getTableAggregators(Mockito.eq("table1"))).thenReturn(table1AggregatorMap);
        Mockito.when(tcu.getTableAggregators(Mockito.eq("table2"))).thenReturn(table2AggregatorMap);

        AggregatingReducerTest.TestAggregatingReducer aggregatingReducer = new AggregatingReducerTest.TestAggregatingReducer();
        aggregatingReducer.tcu = tcu;
        aggregatingReducer.configureAggregators(conf);

        assertCombineList(new String[] {"testCombiner1", "testCombiner2"}, aggregatingReducer, new Text("table1"), new Key("", "fam1", "qual1"));
        assertCombineList(new String[] {"testCombiner3", "testCombiner"}, aggregatingReducer, new Text("table2"), new Key("", "fam1", "qual1"));
        assertCombineList(new String[] {"testCombiner1"}, aggregatingReducer, new Text("table2"), new Key("", "fam2", "qual2"));
    }

    @Test
    public void testConfigureCombiners() throws Exception {
        Map<String,String> optMap;

        Map<Integer,Map<String,String>> table1CombinerMap = new HashMap<>();
        optMap = new HashMap<>();
        optMap.put("columns", "fam5,fam6");
        optMap.put(ITERATOR_CLASS_MARKER, "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner3");
        table1CombinerMap.put(1, optMap);

        optMap = new HashMap<>();
        optMap.put("columns", "fam3,fam4");
        optMap.put(ITERATOR_CLASS_MARKER, "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner");
        table1CombinerMap.put(2, optMap);
        optMap = Collections.singletonMap(ITERATOR_CLASS_MARKER, "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner2");
        table1CombinerMap.put(3, optMap);

        setupMocks();
        Mockito.when(tcu.getTableCombiners(Mockito.eq("table1"))).thenReturn(table1CombinerMap);

        AggregatingReducerTest.TestAggregatingReducer aggregatingReducer = new AggregatingReducerTest.TestAggregatingReducer();
        aggregatingReducer.tcu = tcu;
        aggregatingReducer.configureCombiners(conf);

        this.assertCombineList(new String[] {"testCombiner2"}, aggregatingReducer, new Text("table1"), new Key("", "fam1", "qual1"));
        this.assertCombineList(new String[] {"testCombiner", "testCombiner2"}, aggregatingReducer, new Text("table1"), new Key("", "fam3", "qual2"));
        this.assertCombineList(new String[] {"testCombiner3", "testCombiner2"}, aggregatingReducer, new Text("table1"), new Key("", "fam5", "qual3"));
    }

    @Test
    public void testConfigureCombinersMissingIterClazzSetting() throws Exception {
        Map<Integer,Map<String,String>> table1CombinerMap = new HashMap<>();
        optMap = new HashMap<>();
        optMap.put("columns", "fam5,fam6");
        optMap.put(ITERATOR_CLASS_MARKER, "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner3");
        table1CombinerMap.put(1, optMap);
        optMap = Collections.singletonMap("columns", "fam3,fam4");
        table1CombinerMap.put(2, optMap);

        setupMocks();
        Mockito.when(tcu.getTableCombiners(Mockito.eq("table1"))).thenReturn(table1CombinerMap);

        AggregatingReducerTest.TestAggregatingReducer aggregatingReducer = new AggregatingReducerTest.TestAggregatingReducer();
        aggregatingReducer.tcu = tcu;
        assertThrows(RuntimeException.class, () -> aggregatingReducer.configureCombiners(conf));
    }

    @Test
    public void testConfigureCombinersInstantiationError() throws Exception {
        Map<Integer,Map<String,String>> table1CombinerMap = new HashMap<>();
        optMap = new HashMap<>();
        optMap.put("columns", "fam5,fam6");
        optMap.put(ITERATOR_CLASS_MARKER, "datawave.ingest.mapreduce.job.reduce.AggregatingReducerTest$testCombiner4");
        table1CombinerMap.put(1, optMap);

        setupMocks();
        Mockito.when(tcu.getTableCombiners(Mockito.eq("table1"))).thenReturn(table1CombinerMap);

        AggregatingReducerTest.TestAggregatingReducer aggregatingReducer = new AggregatingReducerTest.TestAggregatingReducer();
        aggregatingReducer.tcu = tcu;
        assertThrows(RuntimeException.class, () -> aggregatingReducer.configureCombiners(conf));
    }

    @Test
    public void testColumnToClassMappingColumnSpecific() {
        assertTrue(new CustomColumnToClassMapping(1, Map.of("fam1", testCombiner1.class.getName())).isColumnSpecific());
        assertTrue(new CustomColumnToClassMapping(1, Map.of("fam1:qual1", testCombiner1.class.getName())).isColumnSpecific());
        assertTrue(new CustomColumnToClassMapping(1, Map.of(ColumnSet.encodeColumns(new Text("*"), new Text("qual1")), testCombiner1.class.getName()))
                        .isColumnSpecific());
        assertFalse(new CustomColumnToClassMapping(1, Map.of("*", testCombiner1.class.getName())).isColumnSpecific());
        assertFalse(new CustomColumnToClassMapping(1, Map.of()).isColumnSpecific());
    }

    @Test
    public void testTableAggregatorConfigNoMappingsReturnsSharedEmptyList() {
        TestAggregatingReducer aggregatingReducer = new TestAggregatingReducer();
        aggregatingReducer.combiners.put(new Text("table2"), new TreeSet<>());

        for (Text table : List.of(TABLE, new Text("table2"))) {
            TableAggregatorConfig config = aggregatingReducer.getTableAggregatorConfig(table);
            for (Key key : KEYS) {
                assertTrue(config.getAggregators(key).isEmpty());
                assertSame(config.getAggregators(KEYS.get(0)), config.getAggregators(key));
            }
        }
    }

    @Test
    public void testTableAggregatorConfigAllColumnMappingsReturnFixedList() throws Exception {
        CustomColumnToClassMapping allFromOpts = new CustomColumnToClassMapping(1, Map.of("*", testCombiner1.class.getName()));
        CustomColumnToClassMapping allFromClass = new CustomColumnToClassMapping(2, testCombiner2.class.getName());
        // a column map entry for '*' is registered under its encoded name, which decodes back to the '*' family
        CustomColumnToClassMapping allFromColumns = new CustomColumnToClassMapping(
                        Map.of(ColumnSet.encodeColumns(new Text("*"), null), Maps.immutableEntry(Map.of("all", "true"), testCombiner3.class.getName())), 3);
        assertFalse(allFromOpts.isColumnSpecific());
        assertFalse(allFromClass.isColumnSpecific());
        assertFalse(allFromColumns.isColumnSpecific());

        TestAggregatingReducer aggregatingReducer = new TestAggregatingReducer();
        aggregatingReducer.combiners.put(TABLE, mappings(allFromOpts, allFromClass, allFromColumns));
        TableAggregatorConfig config = aggregatingReducer.getTableAggregatorConfig(TABLE);

        List<Combiner> fixed = config.getAggregators(KEYS.get(0));
        assertEquals(3, fixed.size());
        for (Key key : KEYS) {
            assertSame(fixed, config.getAggregators(key));
            assertEquals(aggregatingReducer.getAggregators(TABLE, key), config.getAggregators(key));
        }
    }

    @Test
    public void testTableAggregatorConfigColumnSpecificMappingsResolvePerKey() {
        CustomColumnToClassMapping familyAndColumn = new CustomColumnToClassMapping(1,
                        Map.of("fam1:qual1", testCombiner1.class.getName(), "*", testCombiner2.class.getName(), "fam3", testCombiner3.class.getName()));
        CustomColumnToClassMapping all = new CustomColumnToClassMapping(2, Map.of("*", testCombiner.class.getName()));
        assertTrue(familyAndColumn.isColumnSpecific());

        TestAggregatingReducer aggregatingReducer = new TestAggregatingReducer();
        aggregatingReducer.combiners.put(TABLE, mappings(familyAndColumn, all));
        TableAggregatorConfig config = aggregatingReducer.getTableAggregatorConfig(TABLE);

        for (Key key : KEYS) {
            assertEquals(aggregatingReducer.getAggregators(TABLE, key), config.getAggregators(key));
        }
        assertNotSame(config.getAggregators(KEYS.get(0)), config.getAggregators(KEYS.get(0)));
        assertEquals("testCombiner1", config.getAggregators(KEYS.get(0)).get(0).toString());
        assertEquals("testCombiner2", config.getAggregators(KEYS.get(1)).get(0).toString());
        assertEquals("testCombiner3", config.getAggregators(KEYS.get(2)).get(0).toString());
    }

    @Test
    public void testTableAggregatorConfigFlags() {
        TestAggregatingReducer aggregatingReducer = new TestAggregatingReducer();
        aggregatingReducer.useAggregators.put(new Text("table2"), false);
        aggregatingReducer.TSDedupTables.addAll(List.of(new Text("table1"), new Text("table3")));
        aggregatingReducer.noTSDedupTables.add(new Text("table3"));

        TableAggregatorConfig table1 = aggregatingReducer.getTableAggregatorConfig(new Text("table1"));
        assertTrue(table1.useAggregators());
        assertTrue(table1.useTSDedup());

        TableAggregatorConfig table2 = aggregatingReducer.getTableAggregatorConfig(new Text("table2"));
        assertFalse(table2.useAggregators());
        assertFalse(table2.useTSDedup());

        // listed in both: no timestamp deduping
        TableAggregatorConfig table3 = aggregatingReducer.getTableAggregatorConfig(new Text("table3"));
        assertTrue(table3.useAggregators());
        assertFalse(table3.useTSDedup());

        // not configured at all: aggregation defaults on
        TableAggregatorConfig unknown = aggregatingReducer.getTableAggregatorConfig(new Text("unknown"));
        assertTrue(unknown.useAggregators());
        assertFalse(unknown.useTSDedup());
    }

    @Test
    public void testTableAggregatorConfigIsMemoizedPerTable() {
        TestAggregatingReducer aggregatingReducer = new TestAggregatingReducer();

        TableAggregatorConfig table1 = aggregatingReducer.getTableAggregatorConfig(new Text("table1"));
        assertSame(table1, aggregatingReducer.getTableAggregatorConfig(new Text("table1")));
        assertSame(table1, aggregatingReducer.lastTableAggregatorConfig);

        // switching tables replaces the last entry, and switching back finds the memoized one
        TableAggregatorConfig table2 = aggregatingReducer.getTableAggregatorConfig(new Text("table2"));
        assertNotSame(table1, table2);
        assertSame(table2, aggregatingReducer.lastTableAggregatorConfig);
        assertSame(table1, aggregatingReducer.getTableAggregatorConfig(new Text("table1")));
        assertSame(table2, aggregatingReducer.getTableAggregatorConfig(new Text("table2")));
        assertEquals(2, aggregatingReducer.tableAggregatorConfigs.size());
    }

    @Test
    public void testTableAggregatorConfigCopiesTableName() {
        TestAggregatingReducer aggregatingReducer = new TestAggregatingReducer();
        aggregatingReducer.useAggregators.put(new Text("table2"), false);

        // the caller's Text is reused for another table after the first lookup
        Text tableName = new Text("table1");
        TableAggregatorConfig table1 = aggregatingReducer.getTableAggregatorConfig(tableName);
        tableName.set("table2");

        assertEquals(new Text("table1"), table1.getTable());
        assertTrue(aggregatingReducer.tableAggregatorConfigs.containsKey(new Text("table1")));
        TableAggregatorConfig table2 = aggregatingReducer.getTableAggregatorConfig(tableName);
        assertNotSame(table1, table2);
        assertFalse(table2.useAggregators());
        assertSame(table1, aggregatingReducer.getTableAggregatorConfig(new Text("table1")));
    }

    private static SortedSet<CustomColumnToClassMapping> mappings(CustomColumnToClassMapping... mappings) {
        return new TreeSet<>(List.of(mappings));
    }

    private void assertCombineList(String[] expected, AggregatingReducerTest.TestAggregatingReducer aggregatingReducer, Text table, Key key) {
        List<Combiner> combiners = aggregatingReducer.getAggregators(table, key);
        List<String> actual = new ArrayList();

        combiners.forEach(combiner -> actual.add(combiner.toString()));
        assertArrayEquals(expected, actual.toArray());
    }

    private class TestAggregatingReducer extends AggregatingReducer<String,String,String,String> {}

    public static class testCombiner3 extends AggregatingReducerTest.testCombiner {
        public testCombiner3() {}
    }

    public static class testCombiner2 extends AggregatingReducerTest.testCombiner {
        public testCombiner2() {}
    }

    public static class testCombiner1 extends AggregatingReducerTest.testCombiner {
        public testCombiner1() {}
    }

    public static class testCombiner extends Combiner {
        public testCombiner() {}

        public Value reduce(Key key, Iterator<Value> iter) {
            return null;
        }

        public String toString() {
            return this.getClass().getSimpleName();
        }
    }
}
