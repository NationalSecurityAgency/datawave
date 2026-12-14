package datawave.core.common.connection;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Collections;
import java.util.List;
import java.util.Map;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.AccumuloException;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.TableId;
import org.apache.accumulo.core.dataImpl.KeyExtent;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.accumulo.inmemory.InMemoryAccumuloClient;
import datawave.accumulo.inmemory.InMemoryInstance;

public class AccumuloTableUtilsTest {

    private AccumuloClient client;

    @BeforeEach
    public void setup() throws Exception {
        InMemoryInstance instance = new InMemoryInstance();
        client = new InMemoryAccumuloClient("root", instance);
    }

    @Test
    public void testGetMajorCompactionCountThrowsWithoutCluster() {
        // The Thrift-based implementation requires a live Accumulo cluster.
        // With InMemoryAccumuloClient, the underlying ClientContext cannot connect
        // to ZooKeeper, so this should throw AccumuloException.
        assertThrows(AccumuloException.class, () -> AccumuloTableUtils.getMajorCompactionCount(client));
    }

    @Test
    public void testGetTableIdForExistingTable() {
        // accumulo.metadata always exists
        TableId id = AccumuloTableUtils.getTableId(client, "accumulo.metadata");
        assertNotNull(id, "Table ID should not be null for existing table");
    }

    @Test
    public void testGetTableIdForNonexistentTable() {
        TableId id = AccumuloTableUtils.getTableId(client, "nonexistent_table");
        assertNull(id, "Table ID should be null for nonexistent table");
    }

    @Test
    public void testLocateTabletsForExistingTable() throws Exception {
        // Create a test table
        client.tableOperations().create("testTable");
        List<Range> ranges = Collections.singletonList(new Range());
        Map<String,Map<KeyExtent,List<Range>>> result = AccumuloTableUtils.locateTablets(client, "testTable", ranges);
        assertNotNull(result, "Result should not be null");
        // With a new table there should be exactly one tablet (the default tablet)
        int totalExtents = result.values().stream().mapToInt(Map::size).sum();
        assertEquals(1, totalExtents, "New table should have exactly one tablet");
    }

    @Test
    public void testGetSplitsWithLocationsForExistingTable() throws Exception {
        client.tableOperations().create("testSplitsTable");
        Map<Text,String> result = AccumuloTableUtils.getSplitsWithLocations(client, "testSplitsTable");
        assertNotNull(result, "Result should not be null");
        // A new table with no splits has one tablet with no end-row, so result should be empty
        assertTrue(result.isEmpty(), "New table with no splits should return empty map");
    }
}
