package datawave.query.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.Scanner;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.accumulo.inmemory.InMemoryAccumuloCache;
import datawave.accumulo.inmemory.InMemoryAccumuloClient;
import datawave.data.type.LcType;
import datawave.data.type.NoOpType;
import datawave.table.constants.TableName;
import datawave.util.time.DateHelper;

class AbstractIngestTest {

    private static final Authorizations AUTHS = new Authorizations("ALL");

    private AccumuloClient client;
    private AbstractIngest ingest;

    @BeforeEach
    void setUp() throws Exception {
        client = new InMemoryAccumuloClient("root", InMemoryAccumuloCache.getDefault().getOrCreate(UUID.randomUUID().toString()));
        ingest = new AbstractIngest(client, AUTHS);
    }

    @AfterEach
    void tearDown() {
        client.close();
    }

    @Test
    void reverseOnlyFieldWritesReversedGlobalIndexWithoutForwardIndex() throws Exception {
        ingest.registerField("NAME", new LcType());
        ingest.registerColumns("NAME", List.of("ri", "e"));
        ingest.writeFV(1, "NAME", "Alice");

        try (Scanner reverse = client.createScanner(TableName.SHARD_RINDEX, AUTHS);
                        Scanner forward = client.createScanner(TableName.SHARD_INDEX, AUTHS);
                        Scanner shard = client.createScanner(TableName.SHARD, AUTHS)) {
            Map.Entry<Key,Value> entry = reverse.iterator().next();
            assertEquals("ecila", entry.getKey().getRow().toString());
            assertEquals("NAME", entry.getKey().getColumnFamily().toString());
            assertEquals(ingest.getRow() + "\0" + ingest.getDatatype(), entry.getKey().getColumnQualifier().toString());
            assertFalse(forward.iterator().hasNext());
            for (Map.Entry<Key,Value> shardEntry : shard) {
                assertFalse(shardEntry.getKey().getColumnFamily().toString().startsWith("fi\0"));
            }
        }
    }

    @Test
    void columnsAndNormalizersAreScopedToDatatype() throws Exception {
        ingest.registerField("NAME", "first", new LcType());
        ingest.registerField("NAME", "second", new NoOpType());
        ingest.registerColumn("NAME", "first", "i");
        ingest.registerColumn("NAME", "first", "e");
        ingest.registerColumn("NAME", "second", "ri");

        ingest.writeFV("first", 1, "NAME", "MiXeD");
        ingest.writeFV("second", 2, "NAME", "MiXeD");

        try (Scanner forward = client.createScanner(TableName.SHARD_INDEX, AUTHS);
                        Scanner reverse = client.createScanner(TableName.SHARD_RINDEX, AUTHS);
                        Scanner shard = client.createScanner(TableName.SHARD, AUTHS)) {
            Iterator<Map.Entry<Key,Value>> forwardEntries = forward.iterator();
            Map.Entry<Key,Value> forwardEntry = forwardEntries.next();
            assertEquals("mixed", forwardEntry.getKey().getRow().toString());
            assertEquals(ingest.getRow() + "\0first", forwardEntry.getKey().getColumnQualifier().toString());
            assertFalse(forwardEntries.hasNext());

            Iterator<Map.Entry<Key,Value>> reverseEntries = reverse.iterator();
            Map.Entry<Key,Value> reverseEntry = reverseEntries.next();
            assertEquals("DeXiM", reverseEntry.getKey().getRow().toString());
            assertEquals(ingest.getRow() + "\0second", reverseEntry.getKey().getColumnQualifier().toString());
            assertFalse(reverseEntries.hasNext());

            for (Map.Entry<Key,Value> entry : shard) {
                assertFalse(entry.getKey().getColumnFamily().toString().startsWith("second\0"));
            }
        }
    }

    @Test
    void defaultColumnOverloadsDoNotConfigureOtherDatatypes() throws Exception {
        ingest.registerField("NAME", new LcType());
        ingest.registerField("NAME", "other", new LcType());
        ingest.registerColumn("NAME", "e");
        ingest.registerWriteGatingColumns("NAME", List.of("i"));

        ingest.writeFV(1, "NAME", "Alice");
        ingest.writeFV("other", 2, "NAME", "Bob");

        try (Scanner forward = client.createScanner(TableName.SHARD_INDEX, AUTHS); Scanner shard = client.createScanner(TableName.SHARD, AUTHS)) {
            Iterator<Map.Entry<Key,Value>> entries = forward.iterator();
            assertEquals(ingest.getRow() + "\0" + ingest.getDatatype(), entries.next().getKey().getColumnQualifier().toString());
            assertFalse(entries.hasNext());
            for (Map.Entry<Key,Value> entry : shard) {
                assertFalse(entry.getKey().getColumnFamily().toString().startsWith("other\0"));
            }
        }
    }

    @Test
    void termFrequenciesUseRequestedRowAndDatatype() throws Exception {
        String row = "20260709_2";
        String datatype = "other";
        ingest.registerField("TEXT", datatype, new LcType());
        ingest.registerColumns("TEXT", datatype, List.of("i", "tf"));

        ingest.writeTokenized(row, datatype, 3, "TEXT.1", "Some Text");

        int count = 0;
        try (Scanner shard = client.createScanner(TableName.SHARD, AUTHS)) {
            for (Map.Entry<Key,Value> entry : shard) {
                Key key = entry.getKey();
                if (key.getColumnFamily().toString().equals("tf")) {
                    assertEquals(row, key.getRow().toString());
                    assertTrue(key.getColumnQualifier().toString().startsWith(datatype + "\0" + ingest.uid(3) + "\0"));
                    assertEquals(DateHelper.parse("20260709").getTime(), key.getTimestamp());
                    count++;
                }
            }
        }
        assertEquals(2, count);
    }

    @Test
    void writeTokenizedForRowUsesDefaultDatatype() throws Exception {
        String row = "20260709_2";
        ingest.registerField("TEXT", new LcType());
        ingest.registerColumns("TEXT", List.of("i", "tf"));

        ingest.writeTokenizedForRow(row, 3, "TEXT.1", "MiXeD");

        try (Scanner shard = client.createScanner(TableName.SHARD, AUTHS)) {
            shard.fetchColumnFamily(new Text("tf"));
            Iterator<Map.Entry<Key,Value>> entries = shard.iterator();
            Key key = entries.next().getKey();
            assertEquals(row, key.getRow().toString());
            assertEquals(ingest.getDatatype() + "\0" + ingest.uid(3) + "\0mixed\0TEXT.1", key.getColumnQualifier().toString());
            assertFalse(entries.hasNext());
        }
    }
}
