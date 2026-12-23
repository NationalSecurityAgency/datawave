package datawave.query.jexl.functions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.fail;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchWriter;
import org.apache.accumulo.core.client.BatchWriterConfig;
import org.apache.accumulo.core.data.Mutation;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.user.SummingCombiner;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.apache.commons.jexl3.parser.ASTJexlScript;
import org.apache.commons.jexl3.parser.ASTStringLiteral;
import org.apache.commons.jexl3.parser.JexlNode;
import org.apache.commons.jexl3.parser.ParseException;
import org.apache.hadoop.io.Text;
import org.apache.log4j.Logger;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.ComponentScan;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;

import datawave.data.type.DateType;
import datawave.data.type.LcNoDiacriticsType;
import datawave.data.type.Type;
import datawave.ingest.data.TypeRegistry;
import datawave.ingest.protobuf.Uid;
import datawave.query.QueryParameters;
import datawave.query.QueryTestTableHelper;
import datawave.query.index.day.IndexIngestUtil;
import datawave.query.jexl.JexlASTHelper;
import datawave.query.jexl.visitors.JexlStringBuildingVisitor;
import datawave.query.jexl.visitors.TreeEqualityVisitor;
import datawave.query.tables.ShardQueryLogic;
import datawave.query.util.AbstractQueryTest;
import datawave.table.constants.MetadataColumnFamilyConstants;
import datawave.table.constants.TableName;
import datawave.table.hash.UID;

/**
 * Integration tests for {@code filter:timeFunction} with the inline time functions {@code arg:now()} and {@code arg:today()}, and their Lucene equivalents
 * {@code NOW()} and {@code TODAY()}.
 * <p>
 * Every event's EVENT_DATE is written relative to the time the data is ingested, so the same scenarios match no matter when the tests run:
 * <ul>
 * <li>LAST_MONTH: 30 days before ingest</li>
 * <li>LAST_WEEK: 7 days before ingest</li>
 * <li>NEXT_WEEK: 7 days after ingest</li>
 * <li>NEXT_MONTH: 30 days after ingest</li>
 * </ul>
 * The exception is FIXED, in a CATEGORY of its own, whose EVENT_DATE is always 2021-10-07 so that it can be compared with literal dates.
 * <p>
 * The thresholds the tests use leave at least six days of margin on either side, so the outcome depends neither on how long the tests take nor on the time of
 * day they run.
 * <p>
 * The inline time functions are replaced with the current time during planning, so expected plans are written with the placeholders {@value #NOW} and
 * {@value #TODAY}. The values substituted into the actual plan are verified to fall within the time the test ran, and the plan is then compared in full.
 */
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
public class TimeFilterFunctionsTest extends AbstractQueryTest {

    private static final Logger log = Logger.getLogger(TimeFilterFunctionsTest.class);
    private static final Authorizations auths = new Authorizations("ALL");

    /**
     * Placeholder in an expected plan for the value substituted for {@code arg:now()}.
     */
    private static final String NOW = "${now}";

    /**
     * Placeholder in an expected plan for the value substituted for {@code arg:today()}.
     */
    private static final String TODAY = "${today}";

    private static final long TWO_WEEKS = TimeUnit.DAYS.toMillis(14);

    private static final long SIXTY_DAYS = TimeUnit.DAYS.toMillis(60);

    private static AccumuloClient client;

    @Autowired
    @Qualifier("EventQuery")
    protected ShardQueryLogic logic;

    /**
     * The expected plan, possibly containing {@link #NOW} and {@link #TODAY}.
     */
    private String expectedPlan;

    /**
     * When the current test started, i.e. the earliest time {@code arg:now()} may have been resolved to.
     */
    private long testStart;

    @BeforeAll
    public static void beforeAll() throws Exception {
        TimeZone.setDefault(TimeZone.getTimeZone("GMT"));
        QueryTestTableHelper helper = new QueryTestTableHelper(TimeFilterFunctionsTest.class.toString(), log);
        client = helper.client;
        TimeFunctionIngest.writeItAll(client, Instant.now());
    }

    @AfterAll
    public static void afterAll() {
        TypeRegistry.reset();
    }

    @BeforeEach
    public void beforeEach() {
        setClientForTest(client);
        logic.setFullTableScanEnabled(true);
        givenDate(TimeFunctionIngest.DATE);
        expectedPlan = null;
        testStart = System.currentTimeMillis();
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
        // The plan is asserted in extraAssertions(), once the values substituted for the inline time functions are known.
        disableQueryPlanAssertion();
    }

    @Override
    protected void extraAssertions() {
        assertPlanWithInlineTimes();
    }

    /**
     * Verify that {@code arg:now()} is replaced with the current time and matches events more than two weeks in the past: {@code now - EVENT_DATE > 2 weeks} is
     * true only for LAST_MONTH (30 days ago), and not for LAST_WEEK (7 days ago) or either future event.
     */
    @Test
    public void testNowMatches() throws Exception {
        givenQuery("CATEGORY == 'event' && filter:timeFunction(arg:now(), EVENT_DATE, '-', '>', 1209600000L)"); // more than 2 weeks ago
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', " + TWO_WEEKS + ")");
        expectUUIDs(Set.of("LAST_MONTH"));
        planAndExecuteQuery();
    }

    /**
     * Verify that {@code arg:now()} can match more than one event: {@code now - EVENT_DATE > 0} matches every event in the past, LAST_MONTH and LAST_WEEK, and
     * neither future event.
     */
    @Test
    public void testNowMatchesMultiple() throws Exception {
        givenQuery("CATEGORY == 'event' && filter:timeFunction(arg:now(), EVENT_DATE, '-', '>', 0)"); // in the past
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', 0)");
        expectUUIDs(Set.of("LAST_MONTH", "LAST_WEEK"));
        planAndExecuteQuery();
    }

    /**
     * Verify that {@code arg:now()} excludes every event when none is far enough in the past: {@code now - EVENT_DATE > 60 days} matches nothing, since the
     * oldest event, LAST_MONTH, is 30 days ago.
     */
    @Test
    public void testNowDoesNotMatch() throws Exception {
        givenQuery("CATEGORY == 'event' && filter:timeFunction(arg:now(), EVENT_DATE, '-', '>', 5184000000L)"); // more than 60 days ago
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', " + SIXTY_DAYS + ")");
        expectResultCount(0);
        planAndExecuteQuery();
    }

    /**
     * Verify that {@code arg:today()} is replaced with the end of the current day and matches events more than two weeks in the future:
     * {@code EVENT_DATE - today > 2 weeks} is true only for NEXT_MONTH (30 days ahead), and not for NEXT_WEEK (7 days ahead) or either past event.
     */
    @Test
    public void testTodayMatches() throws Exception {
        givenQuery("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, arg:today(), '-', '>', 1209600000L)"); // more than 2 weeks after today
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, " + TODAY + ", '-', '>', " + TWO_WEEKS + ")");
        expectUUIDs(Set.of("NEXT_MONTH"));
        planAndExecuteQuery();
    }

    /**
     * Verify that {@code arg:today()} works with a negative delta to match events in the past: {@code EVENT_DATE - today < -2 weeks} is true only for
     * LAST_MONTH (30 days ago), and not for LAST_WEEK (7 days ago) or either future event.
     */
    @Test
    public void testTodayMatchesNegativeDelta() throws Exception {
        givenQuery("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, arg:today(), '-', '<', -1209600000L)"); // more than 2 weeks before today
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, " + TODAY + ", '-', '<', -" + TWO_WEEKS + ")");
        expectUUIDs(Set.of("LAST_MONTH"));
        planAndExecuteQuery();
    }

    /**
     * Verify that {@code arg:today()} excludes every event when none is far enough in the future: {@code EVENT_DATE - today > 60 days} matches nothing, since
     * the furthest event, NEXT_MONTH, is 30 days ahead.
     */
    @Test
    public void testTodayDoesNotMatch() throws Exception {
        givenQuery("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, arg:today(), '-', '>', 5184000000L)"); // more than 60 days after today
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, " + TODAY + ", '-', '>', " + SIXTY_DAYS + ")");
        expectResultCount(0);
        planAndExecuteQuery();
    }

    /**
     * Verify that {@code arg:now()} and {@code arg:today()} can be used in separate time functions of the same query, and that both are resolved from the same
     * instant: {@code now - EVENT_DATE > 0} matches LAST_MONTH and LAST_WEEK, and {@code EVENT_DATE - today < -2 weeks} narrows that to LAST_MONTH.
     */
    @Test
    public void testNowAndTodayInSameQuery() throws Exception {
        // in the past, and more than 2 weeks before today
        givenQuery("CATEGORY == 'event' && filter:timeFunction(arg:now(), EVENT_DATE, '-', '>', 0) && filter:timeFunction(EVENT_DATE, arg:today(), '-', '<', -1209600000L)");
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', 0) && filter:timeFunction(EVENT_DATE, " + TODAY
                        + ", '-', '<', -" + TWO_WEEKS + ")");
        expectUUIDs(Set.of("LAST_MONTH"));
        planAndExecuteQuery();
    }

    /**
     * Verify that the Lucene {@code NOW()} is translated to {@code arg:now()} and matches events more than two weeks in the past:
     * {@code #TIME_FUNCTION(NOW(), EVENT_DATE, '-', '>', '1209600000')} matches only LAST_MONTH (30 days ago).
     */
    @Test
    public void testLuceneNowMatches() throws Exception {
        givenParameter(QueryParameters.QUERY_SYNTAX, "LUCENE");
        givenQuery("CATEGORY:event AND #TIME_FUNCTION(NOW(), EVENT_DATE, '-', '>', '1209600000')"); // more than 2 weeks ago
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', " + TWO_WEEKS + ")");
        expectUUIDs(Set.of("LAST_MONTH"));
        planAndExecuteQuery();
    }

    /**
     * Verify that the Lucene {@code NOW()} is translated to {@code arg:now()} and excludes every event when none is far enough in the past:
     * {@code #TIME_FUNCTION(NOW(), EVENT_DATE, '-', '>', '5184000000')} matches nothing, since the oldest event, LAST_MONTH, is 30 days ago.
     */
    @Test
    public void testLuceneNowDoesNotMatch() throws Exception {
        givenParameter(QueryParameters.QUERY_SYNTAX, "LUCENE");
        givenQuery("CATEGORY:event AND #TIME_FUNCTION(NOW(), EVENT_DATE, '-', '>', '5184000000')"); // more than 60 days ago
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(" + NOW + ", EVENT_DATE, '-', '>', " + SIXTY_DAYS + ")");
        expectResultCount(0);
        planAndExecuteQuery();
    }

    /**
     * Verify that the Lucene {@code TODAY()} is translated to {@code arg:today()} and matches events more than two weeks in the future:
     * {@code #TIME_FUNCTION(EVENT_DATE, TODAY(), '-', '>', '1209600000')} matches only NEXT_MONTH (30 days ahead).
     */
    @Test
    public void testLuceneTodayMatches() throws Exception {
        givenParameter(QueryParameters.QUERY_SYNTAX, "LUCENE");
        givenQuery("CATEGORY:event AND #TIME_FUNCTION(EVENT_DATE, TODAY(), '-', '>', '1209600000')"); // more than 2 weeks after today
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, " + TODAY + ", '-', '>', " + TWO_WEEKS + ")");
        expectUUIDs(Set.of("NEXT_MONTH"));
        planAndExecuteQuery();
    }

    /**
     * Verify that the Lucene {@code TODAY()} is translated to {@code arg:today()} and excludes every event when none is far enough in the future:
     * {@code #TIME_FUNCTION(EVENT_DATE, TODAY(), '-', '>', '5184000000')} matches nothing, since the furthest event, NEXT_MONTH, is 30 days ahead.
     */
    @Test
    public void testLuceneTodayDoesNotMatch() throws Exception {
        givenParameter(QueryParameters.QUERY_SYNTAX, "LUCENE");
        givenQuery("CATEGORY:event AND #TIME_FUNCTION(EVENT_DATE, TODAY(), '-', '>', '5184000000')"); // more than 60 days after today
        expectPlanWithInlineTimes("CATEGORY == 'event' && filter:timeFunction(EVENT_DATE, " + TODAY + ", '-', '>', " + SIXTY_DAYS + ")");
        expectResultCount(0);
        planAndExecuteQuery();
    }

    /**
     * Verify that a literal yyyyMMdd date is parsed as a date, regardless of whether it is quoted, rather than as milliseconds since the epoch: FIXED is one
     * day after 2021-10-06, so the difference is less than two days. The Lucene parser removes the quotes, so both Lucene queries should result in an unquoted
     * date.
     */
    @ParameterizedTest(name = "{0}: {1}")
    // @formatter:off
    @CsvSource(delimiter = '|', quoteCharacter = '"', value = {
            "JEXL   | CATEGORY == 'fixed' && filter:timeFunction(EVENT_DATE, 20211006, '-', '<', 172800000)   | 20211006",
            "JEXL   | CATEGORY == 'fixed' && filter:timeFunction(EVENT_DATE, '20211006', '-', '<', 172800000) | '20211006'",
            "LUCENE | CATEGORY:fixed AND #TIME_FUNCTION(EVENT_DATE, 20211006, '-', '<', 172800000)            | 20211006",
            "LUCENE | CATEGORY:fixed AND #TIME_FUNCTION(EVENT_DATE, '20211006', '-', '<', 172800000)          | 20211006"})
    // @formatter:on
    public void testLiteralDateMatches(String syntax, String query, String plannedDate) throws Exception {
        givenParameter(QueryParameters.QUERY_SYNTAX, syntax);
        givenQuery(query);
        expectPlanWithInlineTimes("CATEGORY == 'fixed' && filter:timeFunction(EVENT_DATE, " + plannedDate + ", '-', '<', 172800000)");
        expectUUIDs(Set.of("FIXED"));
        planAndExecuteQuery();
    }

    /**
     * Set the expected plan, using {@link #NOW} and {@link #TODAY} in place of the values substituted for {@code arg:now()} and {@code arg:today()}.
     *
     * @param plan
     *            the expected plan
     */
    private void expectPlanWithInlineTimes(String plan) {
        this.expectedPlan = plan;
    }

    /**
     * Verify that the values substituted for the inline time functions fall within the time the test ran, then compare the plan with the expected plan.
     * {@code arg:now()} must have resolved to a time between the start of the test and now. {@code arg:today()} must have resolved to the last millisecond of
     * the GMT day of that time: exactly the day of {@code arg:now()} if the query used both, since they are read from the same instant.
     */
    private void assertPlanWithInlineTimes() {
        assertNotNull(expectedPlan, "The expected plan must be set");
        long testEnd = System.currentTimeMillis();
        ASTJexlScript plan = logic.getConfig().getQueryTree();
        String planString = JexlStringBuildingVisitor.buildQuery(plan);
        Set<Long> times = new TreeSet<>();
        collectTimes(plan, times);

        String expected = expectedPlan;
        Long now = null;
        if (expected.contains(NOW)) {
            Set<Long> nowValues = times.stream().filter(n -> n >= testStart && n <= testEnd).collect(Collectors.toSet());
            assertEquals(1, nowValues.size(), "Expected one value for arg:now() between " + testStart + " and " + testEnd + " in plan: " + planString);
            now = nowValues.iterator().next();
            expected = expected.replace(NOW, toDateLiteral(now));
        }

        if (expected.contains(TODAY)) {
            // the test may have run across midnight GMT, unless arg:now() pins the instant that was used
            Set<Long> candidates = now != null ? Set.of(endOfDay(now)) : new HashSet<>(List.of(endOfDay(testStart), endOfDay(testEnd)));
            Set<Long> todayValues = times.stream().filter(candidates::contains).collect(Collectors.toSet());
            assertEquals(1, todayValues.size(), "Expected one value for arg:today() of " + candidates + " in plan: " + planString);
            expected = expected.replace(TODAY, toDateLiteral(todayValues.iterator().next()));
        }

        // Compare the plan as reparsed from its string, as the planner folds a negative literal into a single node where the parser produces a unary minus.
        try {
            ASTJexlScript expectedScript = JexlASTHelper.parseAndFlattenJexlQuery(expected);
            ASTJexlScript plannedScript = JexlASTHelper.parseAndFlattenJexlQuery(planString);
            if (!TreeEqualityVisitor.isEqual(expectedScript, plannedScript)) {
                fail("Planned query did not match expectation: " + TreeEqualityVisitor.checkEquality(expectedScript, plannedScript).getReason() + "\nexpected: "
                                + expected + "\nplanned:  " + planString);
            }
        } catch (ParseException e) {
            fail("Failed to parse query: " + expected + " or " + planString, e);
        }
    }

    private static long endOfDay(long millis) {
        return ArgumentFunctions.today(Clock.fixed(Instant.ofEpochMilli(millis), ZoneOffset.UTC)).toEpochMilli();
    }

    private static String toDateLiteral(long millis) {
        return "'" + TimeFunctionIngest.EVENT_DATE_FORMAT.format(Instant.ofEpochMilli(millis)) + "'";
    }

    private static void collectTimes(JexlNode node, Set<Long> times) {
        if (node instanceof ASTStringLiteral) {
            try {
                times.add(Instant.parse(((ASTStringLiteral) node).getLiteral()).toEpochMilli());
            } catch (DateTimeParseException e) {
                // not a substituted time, e.g. an operator
            }
        }
        for (int i = 0; i < node.jjtGetNumChildren(); i++) {
            collectTimes(node.jjtGetChild(i), times);
        }
    }

    /**
     * Writes one event per entry of {@link Event}, each with an indexed CATEGORY, a UUID naming the event, and an EVENT_DATE. The EVENT_DATE is relative to the
     * ingest time for events with a CATEGORY of 'event', and fixed for the event with a CATEGORY of 'fixed'.
     */
    private static class TimeFunctionIngest {

        static final String DATE = "20250101";
        private static final String SHARD = DATE + "_0";
        private static final String DATATYPE = "test";
        private static final ColumnVisibility VISIBILITY = new ColumnVisibility("ALL");
        private static final Value EMPTY_VALUE = new Value(new byte[0]);
        private static final long TIMESTAMP = Instant.parse("2025-01-01T00:00:00Z").toEpochMilli();
        private static final DateTimeFormatter EVENT_DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);
        private static final Type<?> lcNoDiacriticsType = new LcNoDiacriticsType();
        private static final Type<?> dateType = new DateType();

        private enum Event {
            LAST_MONTH(-30), LAST_WEEK(-7), NEXT_WEEK(7), NEXT_MONTH(30), FIXED(Instant.parse("2021-10-07T00:00:00Z"));

            private final String category;
            private final int daysFromIngest;
            private final Instant fixedDate;

            Event(int daysFromIngest) {
                this.category = "event";
                this.daysFromIngest = daysFromIngest;
                this.fixedDate = null;
            }

            Event(Instant fixedDate) {
                this.category = "fixed";
                this.daysFromIngest = 0;
                this.fixedDate = fixedDate;
            }

            Instant eventDate(Instant ingestTime) {
                return fixedDate != null ? fixedDate : ingestTime.plus(daysFromIngest, ChronoUnit.DAYS);
            }

            String uid() {
                return UID.builder().newId(name().getBytes(), (Date) null).toString();
            }
        }

        static void writeItAll(AccumuloClient client, Instant ingestTime) throws Exception {
            BatchWriterConfig config = new BatchWriterConfig().setMaxMemory(1000L).setMaxLatency(1, TimeUnit.SECONDS).setMaxWriteThreads(1);

            // The events and the field index.
            try (BatchWriter bw = client.createBatchWriter(TableName.SHARD, config)) {
                Mutation mutation = new Mutation(SHARD);
                for (Event event : Event.values()) {
                    String eventDate = EVENT_DATE_FORMAT.format(event.eventDate(ingestTime));
                    String columnFamily = DATATYPE + "\u0000" + event.uid();
                    mutation.put(columnFamily, "UUID\u0000" + event.name(), VISIBILITY, TIMESTAMP, EMPTY_VALUE);
                    mutation.put(columnFamily, "CATEGORY\u0000" + event.category, VISIBILITY, TIMESTAMP, EMPTY_VALUE);
                    mutation.put(columnFamily, "EVENT_DATE\u0000" + eventDate, VISIBILITY, TIMESTAMP, EMPTY_VALUE);
                    mutation.put("fi\u0000CATEGORY", lcNoDiacriticsType.normalize(event.category) + "\u0000" + DATATYPE + "\u0000" + event.uid(), VISIBILITY,
                                    TIMESTAMP, EMPTY_VALUE);
                }
                bw.addMutation(mutation);
            }

            // The shard index.
            try (BatchWriter bw = client.createBatchWriter(TableName.SHARD_INDEX, config)) {
                for (String category : List.of("event", "fixed")) {
                    Uid.List.Builder uids = Uid.List.newBuilder();
                    for (Event event : Event.values()) {
                        if (event.category.equals(category)) {
                            uids.addUID(event.uid());
                        }
                    }
                    uids.setCOUNT(uids.getUIDCount());
                    uids.setIGNORE(false);
                    Mutation mutation = new Mutation(lcNoDiacriticsType.normalize(category));
                    mutation.put("CATEGORY", SHARD + "\u0000" + DATATYPE, VISIBILITY, TIMESTAMP, new Value(uids.build().toByteArray()));
                    bw.addMutation(mutation);
                }
            }

            // The metadata.
            try (BatchWriter bw = client.createBatchWriter(QueryTestTableHelper.MODEL_TABLE_NAME, config)) {
                bw.addMutation(fieldMetadata("UUID", lcNoDiacriticsType, false));
                bw.addMutation(fieldMetadata("CATEGORY", lcNoDiacriticsType, true));
                bw.addMutation(fieldMetadata("EVENT_DATE", dateType, false));
            }
            try (BatchWriter bw = client.createBatchWriter(TableName.METADATA)) {
                Mutation mutation = new Mutation("num_shards");
                mutation.put("ns", DATE + "_1", new Value());
                bw.addMutation(mutation);
            }

            // The other versions of the shard index that AbstractQueryTest runs each query against.
            new IndexIngestUtil().write(client, auths);
        }

        private static Mutation fieldMetadata(String field, Type<?> type, boolean indexed) {
            Mutation mutation = new Mutation(field);
            mutation.put(MetadataColumnFamilyConstants.COLF_E, new Text(DATATYPE), EMPTY_VALUE);
            mutation.put(MetadataColumnFamilyConstants.COLF_F, new Text(DATATYPE + "\u0000" + DATE),
                            new Value(SummingCombiner.VAR_LEN_ENCODER.encode((long) Event.values().length)));
            if (indexed) {
                mutation.put(MetadataColumnFamilyConstants.COLF_I, new Text(DATATYPE), EMPTY_VALUE);
            }
            mutation.put(MetadataColumnFamilyConstants.COLF_T, new Text(DATATYPE + "\u0000" + type.getClass().getName()), EMPTY_VALUE);
            return mutation;
        }
    }
}
