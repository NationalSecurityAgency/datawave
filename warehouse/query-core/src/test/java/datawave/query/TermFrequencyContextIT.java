package datawave.query;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.security.Authorizations;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;

import datawave.accumulo.inmemory.InMemoryAccumuloClient;
import datawave.accumulo.inmemory.InMemoryInstance;
import datawave.data.type.LcType;
import datawave.query.attributes.Attribute;
import datawave.query.attributes.Attributes;
import datawave.query.planner.DatePartitionedQueryPlanner;
import datawave.query.planner.QueryPlanner;
import datawave.query.tables.ShardQueryLogic;
import datawave.query.util.AbstractIngest;
import datawave.query.util.AbstractQueryTest;
import datawave.table.constants.TableName;

@ExtendWith(SpringExtension.class)
@ComponentScan(basePackages = "datawave.query")
// @formatter:off
@ContextConfiguration(locations = {
        "classpath:datawave/query/QueryLogicFactory.xml",
        "classpath:beanRefContext.xml",
        "classpath:MarkingFunctionsContext.xml",
        "classpath:MetadataHelperContext.xml",
        "classpath:CacheContext.xml"})
// @formatter:on
public class TermFrequencyContextIT extends AbstractQueryTest {

    private static final Logger log = LoggerFactory.getLogger(TermFrequencyContextIT.class);

    @TempDir
    public static Path folder;

    private static final Authorizations auths = new Authorizations("ALL");

    protected static AccumuloClient client = null;

    protected static AbstractIngest ingest = null;

    @Autowired
    @Qualifier("EventQuery")
    protected ShardQueryLogic logic;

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

    @Override
    protected List<String> getIndexTableNames() {
        return List.of(TableName.SHARD_INDEX);
    }

    @BeforeAll
    public static void beforeAll() throws Exception {

        InMemoryInstance i = new InMemoryInstance(TermFrequencyContextIT.class.getName());
        client = new InMemoryAccumuloClient("", i);

        ingest = new AbstractIngest(client, auths);
        ingest.registerField("TF", new LcType());
        ingest.registerColumns("TF", List.of("i", "tf"));

        ingest.registerField("ID", new LcType());
        ingest.registerColumns("ID", List.of("i", "e"));

        // mark TOK (and only TOK) as a content-expansion field, i.e. a field eligible for unfielded content:phrase() queries.
        // this mirrors real deployments where content expansion fields are explicitly curated, so TF is *not* a content
        // expansion field. this matters because TermOffsetPopulator only writes a TF-column entry with
        // contentExpansionField=true when the field is (or is unconfigured and therefore defaults to) a content expansion
        // field; otherwise it writes contentExpansionField=false.
        ingest.registerField("TOK", new LcType());
        ingest.registerColumns("TOK", List.of("content"));

        // simple event
        ingest.writeFV(1, "ID", "1");

        // simple phrase
        ingest.writeFV(2, "ID", "2");
        ingest.writeTokenized(2, "TF", "see spot run");

        // phrase with context
        ingest.writeFV(3, "ID", "3");
        ingest.writeTokenized(3, "TF.123", "we go to the park");
        ingest.writeTokenized(3, "TF.456", "we go to the ocean");
        ingest.writeTokenized(3, "TF.789", "we go to the playground");
    }

    @BeforeEach
    public void beforeEach() {
        setClientForTest(client);
    }

    @Test
    public void printTables() {
        ingest.printTable(TableName.METADATA);
        ingest.printTable(TableName.SHARD_INDEX, ingest.uid(3));
        ingest.printTable(TableName.SHARD, ingest.uid(3));
    }

    @Test
    public void testSimpleIdQuery() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("ID == '1'");
        expectPlan("ID == '1'");
        expectResultCount(1);
        planAndExecuteQuery();
    }

    @Test
    public void testSeeSpotRun() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'spot', 'run')");
        expectPlan("content:phrase(TF, termOffsetMap, 'spot', 'run') && TF == 'spot' && TF == 'run'");
        expectResultCount(1);
        planAndExecuteQuery();
    }

    @Test
    public void testSpotWithContext() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'spot', 'run')");
        expectPlan("content:phrase(TF, termOffsetMap, 'spot', 'run') && TF == 'spot' && TF == 'run'");
        expectResultCount(1);
        planAndExecuteQuery();
    }

    @Test
    public void testToThePark() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park')");
        expectPlan("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'to' && TF == 'the' && TF == 'park'");
        expectResultCount(1);
        planAndExecuteQuery();
    }

    /**
     * The token context is part of the hit term by default. This is the control for {@link #testToTheParkWithHitTermTokenContextStripped()}.
     */
    @Test
    public void testToTheParkHitTerm() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park')");
        applyDocumentTransforms();
        expectPlan("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'to' && TF == 'the' && TF == 'park'");
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF.123:to the park");
        planAndExecuteQuery();
    }

    /**
     * The phrase matched TF.123, but with the strip parameter set the hit term names the field the document actually carries.
     */
    @Test
    public void testToTheParkWithHitTermTokenContextStripped() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park')");
        givenParameter(QueryParameters.STRIP_HIT_TERM_GROUPING_CONTEXT, "true");
        applyDocumentTransforms();
        expectPlan("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'to' && TF == 'the' && TF == 'park'");
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF:to the park");
        planAndExecuteQuery();
    }

    /**
     * A word that is searched for explicitly is reported in addition to the phrase that contains it.
     */
    @Test
    public void testPhraseAndExplicitWordHitTerm() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'park'");
        // The explicit word cannot be told apart from the expanded words in the plan. Explicit terms are tracked separately and provided to the query iterator.
        expectPlan("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'to' && TF == 'the' && TF == 'park'");
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF.123:to the park", "TF:park");
        planAndExecuteQuery();
    }

    @Test
    public void testPhraseAndExplicitWordHitTermWithLucene() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("TF:\"to the park\" AND TF:PARK");
        givenParameter(QueryParameters.QUERY_SYNTAX, "LUCENE");
        disableQueryPlanAssertion();
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF.123:to the park", "TF:park");
        planAndExecuteQuery();
    }

    @Test
    public void testPhraseOrExplicitWordHitTerm() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("ID == '3' && (content:phrase(TF, termOffsetMap, 'to', 'the', 'park') || TF == 'park')");
        disableQueryPlanAssertion();
        expectResultCount(1);
        expectHitTermsRequiredAllOf("ID:3", "TF.123:to the park", "TF:park");
        planAndExecuteQuery();
    }

    @Test
    public void testPhraseAndExplicitUnfieldedWordHitTerm() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && _ANYFIELD_ == 'park'");
        disableQueryPlanAssertion();
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF.123:to the park", "TF:park");
        planAndExecuteQuery();
    }

    /**
     * The partitioned planner plans a query in two passes. The second pass starts from an expanded phrase, and must use the explicit terms from the first.
     */
    @Test
    public void testPhraseAndExplicitWordHitTermWithPartitionedPlanner() throws Exception {
        QueryPlanner original = logic.getQueryPlanner();
        try {
            logic.setQueryPlanner(new DatePartitionedQueryPlanner());
            givenDate(ingest.getDate());
            givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'park'");
            disableQueryPlanAssertion();
            expectResultCount(1);
            expectHitTermsRequiredAllOf("TF.123:to the park", "TF:park");
            planAndExecuteQuery();
        } finally {
            logic.setQueryPlanner(original);
        }
    }

    /**
     * Only the words of the phrase are removed. A word in the same field that is not part of the phrase, and a term in another field, are still reported.
     */
    @Test
    public void testPhraseAndOtherTermsHitTerm() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && TF == 'ocean' && ID == '3'");
        disableQueryPlanAssertion();
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF.123:to the park", "TF:ocean", "ID:3");
        planAndExecuteQuery();
    }

    /**
     * Words are only covered by a phrase that hit. The words 'park' and 'ocean' exist, but never next to each other.
     */
    @Test
    public void testPhraseMissHitTerm() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'park', 'ocean') || (TF == 'park' && TF == 'ocean')");
        disableQueryPlanAssertion();
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF:park", "TF:ocean");
        planAndExecuteQuery();
    }

    /**
     * Limiting a field to its hits must still keep the words of the phrase in the document.
     */
    @Test
    public void testPhraseWithLimitFields() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'park') && ID == '3'");
        givenParameter(QueryParameters.LIMIT_FIELDS, "TF=-1");
        disableQueryPlanAssertion();
        expectResultCount(1);
        expectHitTermsRequiredAllOf("TF.123:to the park", "ID:3");
        planAndExecuteQuery();

        Set<String> words = new HashSet<>();
        for (Attribute<?> attribute : ((Attributes) results.iterator().next().get("TF")).getAttributes()) {
            words.add(String.valueOf(attribute.getData()));
        }
        assertEquals(Set.of("to", "the", "park"), words);
    }

    @Test
    public void testToTheOcean() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'ocean')");
        expectPlan("content:phrase(TF, termOffsetMap, 'to', 'the', 'ocean') && TF == 'to' && TF == 'the' && TF == 'ocean'");
        expectResultCount(1);
        planAndExecuteQuery();
    }

    @Test
    public void testToThePlayGround() throws Exception {
        givenDate(ingest.getDate());
        givenQuery("content:phrase(TF, termOffsetMap, 'to', 'the', 'playground')");
        expectPlan("content:phrase(TF, termOffsetMap, 'to', 'the', 'playground') && TF == 'to' && TF == 'the' && TF == 'playground'");
        expectResultCount(1);
        planAndExecuteQuery();
    }
}
