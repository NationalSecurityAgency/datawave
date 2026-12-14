package datawave.query;

import java.util.Set;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.hadoop.io.Text;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;

import datawave.accumulo.inmemory.InMemoryAccumuloCache;
import datawave.accumulo.inmemory.InMemoryAccumuloClient;
import datawave.data.type.LcNoDiacriticsType;
import datawave.ingest.data.TypeRegistry;
import datawave.ingest.protobuf.Uid;
import datawave.query.index.day.IndexIngestUtil;
import datawave.query.tables.ShardQueryLogic;
import datawave.query.util.AbstractQueryTest;
import datawave.table.constants.MetadataColumnFamilyConstants;
import datawave.table.constants.TableName;
import datawave.util.time.DateHelper;

/**
 * Exercises regex function expansion through the full planner and query execution with an index-only C field.
 */
@ExtendWith(SpringExtension.class)
@ComponentScan(basePackages = "datawave.query")
// @formatter:off
@ContextConfiguration(locations = {
        "classpath:datawave/query/QueryLogicFactory.xml",
        "classpath:MarkingFunctionsContext.xml",
        "classpath:MetadataHelperContext.xml",
        "classpath:CacheContext.xml"})
// @formatter:on
public class RegexFunctionQueryTest extends AbstractQueryTest {

    private static final Authorizations auths = new Authorizations("ALL");
    private static final String datatype = "regex";
    private static final String day = "20250101";
    private static final String shard = day + "_0";
    private static final long timestamp = DateHelper.parse(day).getTime();
    private static final Value empty = new Value();
    private static AccumuloClient client;

    @Autowired
    @Qualifier("EventQueryNoRules")
    private ShardQueryLogic logic;

    @BeforeAll
    public static void beforeAll() throws Exception {
        client = new InMemoryAccumuloClient("root", InMemoryAccumuloCache.getDefault().getOrCreate(RegexFunctionQueryTest.class.getName()));
        for (String table : Set.of(TableName.SHARD, TableName.SHARD_INDEX, TableName.SHARD_RINDEX, TableName.METADATA)) {
            client.tableOperations().create(table);
        }
        client.securityOperations().changeUserAuthorizations("root", auths);

        try (BatchWriter writer = client.createBatchWriter(TableName.METADATA)) {
            for (String field : Set.of("A", "C", "UUID")) {
                Mutation mutation = new Mutation(field);
                mutation.put(MetadataColumnFamilyConstants.COLF_T, new Text(datatype + "\0" + LcNoDiacriticsType.class.getName()), empty);
                if (!field.equals("C")) {
                    mutation.put(MetadataColumnFamilyConstants.COLF_E, new Text(datatype), empty);
                }
                if (!field.equals("UUID")) {
                    mutation.put(MetadataColumnFamilyConstants.COLF_I, new Text(datatype), empty);
                }
                writer.addMutation(mutation);
            }
            Mutation mutation = new Mutation("num_shards");
            mutation.put("ns", day + "_1", empty);
            writer.addMutation(mutation);
        }
        writeEvent("match", "c");
        writeEvent("miss", "d");
        writeEvent("missing", null);
        try (BatchWriter writer = client.createBatchWriter(TableName.SHARD_INDEX)) {
            Mutation mutation = new Mutation("a");
            Value uids = new Value(Uid.List.newBuilder().setIGNORE(false).setCOUNT(3).addUID("match").addUID("miss").addUID("missing").build().toByteArray());
            mutation.put("A", shard + "\0" + datatype, timestamp, uids);
            writer.addMutation(mutation);
        }
        new IndexIngestUtil().write(client, auths);
    }

    private static void writeEvent(String uid, String cValue) throws Exception {
        try (BatchWriter writer = client.createBatchWriter(TableName.SHARD)) {
            Mutation mutation = new Mutation(shard);
            mutation.put(datatype + "\0" + uid, "A\0a", timestamp, empty);
            mutation.put(datatype + "\0" + uid, "UUID\0" + uid, timestamp, empty);
            mutation.put("fi\0A", "a\0" + datatype + "\0" + uid, timestamp, empty);
            if (cValue != null) {
                mutation.put("fi\0C", cValue + "\0" + datatype + "\0" + uid, timestamp, empty);
            }
            writer.addMutation(mutation);
        }
        if (cValue != null) {
            try (BatchWriter writer = client.createBatchWriter(TableName.SHARD_INDEX)) {
                Value uids = new Value(Uid.List.newBuilder().setIGNORE(false).setCOUNT(1).addUID(uid).build().toByteArray());
                Mutation mutation = new Mutation(cValue);
                mutation.put("C", shard + "\0" + datatype, timestamp, uids);
                writer.addMutation(mutation);
            }
        }
    }

    @BeforeEach
    public void beforeEach() {
        setClientForTest(client);
        logic.setSendTimingToStatsd(false);
        givenDate(day);
    }

    @AfterAll
    public static void afterAll() {
        client.close();
        TypeRegistry.reset();
    }

    @Override
    public ShardQueryLogic getLogic() {
        return logic;
    }

    @Override
    public Authorizations getAuths() {
        return auths;
    }

    @Override
    protected void extraConfigurations() {
        // no-op
    }

    @Override
    protected void extraAssertions() {
        // no-op
    }

    @Test
    public void testNegatedExcludeRegex() throws Exception {
        givenQuery("A == 'a' && !(filter:excludeRegex(C, 'c'))");
        expectPlan("A == 'a' && !(!(C == 'c'))");
        expectResultCount(1);
        expectUUIDs(Set.of("match"));
        planAndExecuteQuery();
    }

    @Test
    public void testNegatedExcludeRegexNoMatch() throws Exception {
        givenQuery("A == 'a' && !(filter:excludeRegex(C, 'z'))");
        expectPlan("A == 'a' && !(!(C =~ 'z'))");
        expectResultCount(0);
        planAndExecuteQuery();
    }

    @Test
    public void testExcludeRegex() throws Exception {
        givenQuery("A == 'a' && filter:excludeRegex(C, 'c')");
        expectPlan("A == 'a' && !(C == 'c')");
        expectResultCount(2);
        expectUUIDs(Set.of("miss", "missing"));
        planAndExecuteQuery();
    }
}
