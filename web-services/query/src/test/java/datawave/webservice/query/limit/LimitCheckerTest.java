package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryNTimes;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link LimitChecker}, using a real {@link ActiveQueryTracker} backed by a test Zookeeper server.
 */
class LimitCheckerTest {

    // User DNs are expected to be normalized before they are given to the checker.
    private static final String userA = "cn=testusera, c=us";
    private static final String userB = "cn=testuserb, c=us";
    private static final String system1 = "SYSTEM-01";
    private static final String system2 = "SYSTEM-02";
    private static final String tldQueryLogic = "TLDQueryLogic";
    private static final String eventQueryLogic = "EventQueryLogic";

    private TestingServer server;
    private CuratorFramework client;
    private ActiveQueryTracker tracker;
    private LimitProvider limitProvider;
    private final List<QueryHeartbeat> heartbeats = new ArrayList<>();

    @BeforeEach
    void setUp() throws Exception {
        server = new TestingServer();
        // @formatter:off
        client = CuratorFrameworkFactory.builder()
                .connectString(server.getConnectString())
                .namespace(QueryLimiterUtils.ZOOKEEPER_NAMESPACE)
                .sessionTimeoutMs(60000)
                .connectionTimeoutMs(60000)
                .retryPolicy(new RetryNTimes(10, 1000))
                .build();
        // @formatter:on
        client.start();
        tracker = new ActiveQueryTracker(client, 10, TimeUnit.SECONDS);
    }

    @AfterEach
    void tearDown() throws IOException {
        heartbeats.forEach(QueryHeartbeat::stopWithoutNotifyingListener);
        heartbeats.clear();
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.close();
        }
    }

    @DisplayName("identifies a limit is not met")
    @Nested
    class LimitsNotMet {

        @DisplayName("when no queries are active")
        @Test
        void noActiveQueries() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(1);
            config.setDefaultUserQueryLimit(1);
            givenConfig(config);

            assertLimitNotMet(userA, system1, tldQueryLogic);
        }

        @DisplayName("when no default system limit is configured")
        @Test
        void noDefaultSystemLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultUserQueryLimit(5);
            givenConfig(config);

            // Start queries for several users on the same system, none of which meet the default user query limit.
            startQueries(4, userA, system1, tldQueryLogic);
            startQueries(4, userB, system1, eventQueryLogic);

            // Verify that no system limit is enforced.
            assertLimitNotMet(userA, system1, tldQueryLogic);
            assertLimitNotMet(userB, system1, eventQueryLogic);
        }
    }

    @DisplayName("identifies when a limit is met for")
    @Nested
    class LimitsMet {

        @DisplayName("the default max user query limit")
        @Test
        void defaultUserQueryLimitMet() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(5);
            givenConfig(config);

            startQueries(1, userA, system1, tldQueryLogic);
            startQueries(1, userA, system1, eventQueryLogic);
            startQueries(1, userA, system2, tldQueryLogic);
            startQueries(1, userA, system2, eventQueryLogic);

            // Verify that four active queries for the same user do not meet a limit.
            assertLimitNotMet(userA, system1, tldQueryLogic);

            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that after we've created five queries for the same user (across different servers and query logics), we have met a limit.
            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 5 running queries");
        }

        @DisplayName("the default system query limit")
        @Test
        void defaultSystemQueryLimitMet() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(8);
            config.setDefaultUserQueryLimit(5);
            givenConfig(config);

            startQueries(2, userA, system1, tldQueryLogic);
            startQueries(2, userA, system1, eventQueryLogic);
            startQueries(3, userB, system1, tldQueryLogic);

            // Verify that seven active queries for the same system do not meet a limit.
            assertLimitNotMet(userA, system1, tldQueryLogic);

            startQueries(1, userB, system1, tldQueryLogic);

            // Verify that after we've created eight queries for the same system (across different users and query logics), we have met a limit.
            assertLimitMet(userA, system1, tldQueryLogic, "System 'SYSTEM-01' has reached limit of 8 running queries");
        }

        @DisplayName("the default query logic group limit")
        @Test
        void defaultQueryLogicGroupLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(10);
            // Set a default limit of 3 TLDQueryLogic queries per user.
            config.setQueryLogicGroupConfigs(List.of(tldGroup(3)));
            givenConfig(config);

            startQueries(1, userA, system1, tldQueryLogic);
            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that two active TLDQueryLogics queries for userA do not meet a limit.
            assertLimitNotMet(userA, system1, tldQueryLogic);

            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that after we've created three queries for userA (across different servers), we have met a limit.
            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");

            // Verify that the user could still create queries for the EventQueryLogic.
            assertLimitNotMet(userA, system1, eventQueryLogic);
        }

        @DisplayName("a custom user query limit")
        @Test
        void customUserQueryLimitMet() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(5);

            // Set a custom limit of 8 queries for userA.
            UserLimitConfiguration userConfig = new UserLimitConfiguration();
            userConfig.setUserDn(userA);
            userConfig.setQueryLimit(8);
            config.setUserConfigs(List.of(userConfig));
            givenConfig(config);

            startQueries(3, userA, system1, tldQueryLogic);
            startQueries(4, userA, system2, eventQueryLogic);

            // Verify that seven active queries for userA do not meet a limit.
            assertLimitNotMet(userA, system1, tldQueryLogic);

            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that after we've created eight queries for userA (across different servers), we have met a limit.
            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 8 running queries");

            startQueries(5, userB, system1, eventQueryLogic);

            // Verify that userB, who has no custom limit, may not have more than 5 queries.
            assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 5 running queries");
        }

        @DisplayName("a custom user query logic group limit")
        @Test
        void customUserQueryLogicGroupLimitMet() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(10);
            // Set a default limit of 5 TLDQueryLogic queries per user.
            config.setQueryLogicGroupConfigs(List.of(tldGroup(5)));

            // Set a custom limit of 3 TLDQueryLogic queries for userA.
            UserLimitConfiguration userConfig = new UserLimitConfiguration();
            userConfig.setUserDn(userA);
            userConfig.setQueryLogicGroupLimits(Map.of("TLD", 3));
            config.setUserConfigs(List.of(userConfig));
            givenConfig(config);

            startQueries(1, userA, system1, tldQueryLogic);
            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that two active TLDQueryLogic queries for userA do not meet a limit.
            assertLimitNotMet(userA, system1, tldQueryLogic);

            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that after we've created three TLDQueryLogic queries for userA (across different servers), we have met a limit.
            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");

            // Verify that userB, who has no custom limit, may have up to 5 TLDQueryLogic queries.
            startQueries(4, userB, system1, tldQueryLogic);
            assertLimitNotMet(userB, system1, tldQueryLogic);

            startQueries(1, userB, system1, tldQueryLogic);
            assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 5 running queries for query logic group 'TLD'");
        }

        @DisplayName("a custom system query limit")
        @Test
        void customSystemQueryLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(25);

            // Set a limit of 10 queries for system2.
            SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
            systemConfig.setSystemPattern(system2);
            systemConfig.setQueryLimit(10);
            config.setSystemConfigs(List.of(systemConfig));
            givenConfig(config);

            startQueries(4, userA, system2, tldQueryLogic);
            startQueries(5, userB, system2, eventQueryLogic);

            // Verify that the nine active queries on system2 do not meet a limit.
            assertLimitNotMet(userA, system2, tldQueryLogic);

            startQueries(1, userA, system2, eventQueryLogic);

            // Verify that after we've created ten queries for system2 (across different users), we have met a limit.
            assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries");

            // Verify that system1 is not bound to the same limit as system2.
            startQueries(15, userB, system1, eventQueryLogic);
            assertLimitNotMet(userB, system1, tldQueryLogic);
        }

        @DisplayName("a custom system query logic group limit")
        @Test
        void customSystemQueryLogicGroupLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(50);
            // Set a default limit of 20 TLDQueryLogic queries per user.
            config.setQueryLogicGroupConfigs(List.of(tldGroup(20)));

            // Set a limit of 10 TLDQueryLogic queries for system2.
            SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
            systemConfig.setSystemPattern(system2);
            systemConfig.setQueryLogicGroupLimits(Map.of("TLD", 10));
            config.setSystemConfigs(List.of(systemConfig));
            givenConfig(config);

            startQueries(4, userA, system2, tldQueryLogic);
            startQueries(5, userB, system2, tldQueryLogic);

            // Verify that nine active TLDQueryLogic queries for system2 do not meet a limit.
            assertLimitNotMet(userA, system2, tldQueryLogic);

            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that after we've created ten TLDQueryLogic queries on system2 (across different users), we have met a limit.
            assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries for query logic group 'TLD'");

            // Verify that system1, which has no custom limit, will not enforce any system-wide limits for TLDQueryLogic queries. TLDQueryLogic query limits
            // outside system2 only apply to individual users. Create enough queries for userA and userB to reach their individual limits.
            startQueries(15, userA, system1, tldQueryLogic);
            startQueries(15, userB, system1, tldQueryLogic);

            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
            assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
        }

        /**
         * Verify that even if a system does not count against the user query limit, the system meeting a custom query limit results in a met limit response.
         */
        @DisplayName("a custom system (that does not count against user limits) query limit")
        @Test
        void customSystemQueryLimitWhereSystemDoesNotCountAgainstUserLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(25);

            // Set a limit of 10 queries for system2.
            SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
            systemConfig.setSystemPattern(system2);
            systemConfig.setQueryLimit(10);
            systemConfig.setCountsAgainstUserLimit(false);
            config.setSystemConfigs(List.of(systemConfig));
            givenConfig(config);

            startQueries(4, userA, system2, tldQueryLogic);
            startQueries(5, userB, system2, eventQueryLogic);

            // Verify that the nine active queries on system2 do not meet a limit.
            assertLimitNotMet(userA, system2, tldQueryLogic);

            startQueries(1, userA, system2, eventQueryLogic);

            // Verify that after we've created ten queries for system2 (across different users), we have met a limit.
            assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries");

            // Verify that system1 is not bound to the same limit as system2.
            startQueries(15, userB, system1, eventQueryLogic);
            assertLimitNotMet(userB, system1, tldQueryLogic);
        }

        /**
         * Verify that even if a system does not count against the user query limit, the system meeting a custom query logic group limit results in a met limit
         * response.
         */
        @DisplayName("a custom system (that does not count against user limits) query logic group limit")
        @Test
        void customSystemQueryLogicGroupLimitWhereSystemDoesNotCountAgainstUserLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(50);
            // Set a default limit of 20 TLDQueryLogic queries per user.
            config.setQueryLogicGroupConfigs(List.of(tldGroup(20)));

            // Set a limit of 10 TLDQueryLogic queries for system2.
            SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
            systemConfig.setSystemPattern(system2);
            systemConfig.setCountsAgainstUserLimit(false);
            systemConfig.setQueryLogicGroupLimits(Map.of("TLD", 10));
            config.setSystemConfigs(List.of(systemConfig));
            givenConfig(config);

            startQueries(4, userA, system2, tldQueryLogic);
            startQueries(5, userB, system2, tldQueryLogic);

            // Verify that nine active TLDQueryLogic queries for system2 do not meet a limit.
            assertLimitNotMet(userA, system2, tldQueryLogic);

            startQueries(1, userA, system2, tldQueryLogic);

            // Verify that after we've created ten TLDQueryLogic queries on system2 (across different users), we have met a limit.
            assertLimitMet(userA, system2, tldQueryLogic, "System 'SYSTEM-02' has reached limit of 10 running queries for query logic group 'TLD'");

            // Create 19 queries on system1 for each user. We should still be under the TLDQueryLogic limit since the system2 queries do not count against
            // the user limit.
            startQueries(19, userA, system1, tldQueryLogic);
            startQueries(19, userB, system1, tldQueryLogic);

            assertLimitNotMet(userA, system1, tldQueryLogic);
            assertLimitNotMet(userB, system1, tldQueryLogic);

            // Create the 20th TLDQueryLogic query for each user on system1. This should meet the limit.
            startQueries(1, userA, system1, tldQueryLogic);
            startQueries(1, userB, system1, tldQueryLogic);

            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
            assertLimitMet(userB, system1, tldQueryLogic, "User 'cn=testuserb, c=us' has reached limit of 20 running queries for query logic group 'TLD'");
        }

        /**
         * Verify that if a system does not count against the user query limit, it does not count towards any limits other than the query limit and any custom
         * query logic group limits specified for the system.
         */
        @DisplayName("a system that does not count towards user limits")
        @Test
        void systemThatDoesNotCountAgainstUserLimit() throws Exception {
            QueryLimitConfiguration config = new QueryLimitConfiguration();
            config.setDefaultSystemQueryLimit(100);
            config.setDefaultUserQueryLimit(20);
            // Set a default limit of 10 TLDQueryLogic queries per user.
            config.setQueryLogicGroupConfigs(List.of(tldGroup(10)));

            // Establish that system2 does not count against the user query limit.
            SystemLimitConfiguration systemConfig = new SystemLimitConfiguration();
            systemConfig.setSystemPattern(system2);
            systemConfig.setCountsAgainstUserLimit(false);
            config.setSystemConfigs(List.of(systemConfig));
            givenConfig(config);

            // Verify that after creating 25 TLDQueryLogic queries on system2, we do not meet any limits since system2 does not count towards user limits.
            startQueries(25, userA, system2, tldQueryLogic);

            assertLimitNotMet(userA, system1, tldQueryLogic);
            assertLimitNotMet(userA, system2, tldQueryLogic);

            // Verify that after creating 10 TLDQueryLogic queries on system1 for userA, we meet the TLDQueryLogic limit.
            startQueries(10, userA, system1, tldQueryLogic);

            assertLimitMet(userA, system1, tldQueryLogic, "User 'cn=testusera, c=us' has reached limit of 10 running queries for query logic group 'TLD'");
        }
    }

    private static QueryLogicGroupLimitConfiguration tldGroup(int limit) {
        QueryLogicGroupLimitConfiguration groupLimitConfig = new QueryLogicGroupLimitConfiguration();
        groupLimitConfig.setGroupName("TLD");
        groupLimitConfig.setQueryLogicPattern("TLDQueryLogic");
        groupLimitConfig.setQueryLimit(limit);
        return groupLimitConfig;
    }

    private void givenConfig(QueryLimitConfiguration config) {
        this.limitProvider = new LimitProvider(config);
    }

    /**
     * Track the given number of queries, counting them against the user's limits only if the system counts against user limits, as the limiter does.
     */
    private void startQueries(int numQueries, String userDn, String system, String queryLogic) {
        boolean systemCountsAgainstUserLimit = limitProvider.systemCountsAgainstUserLimit(system);
        for (int i = 0; i < numQueries; i++) {
            heartbeats.add(tracker.trackQuery(UUID.randomUUID().toString(), userDn, system, queryLogic, systemCountsAgainstUserLimit));
        }
    }

    private void assertLimitNotMet(String userDn, String system, String queryLogic) throws Exception {
        LimitChecker checker = new LimitChecker(limitProvider, tracker, userDn, system, queryLogic);
        checker.checkLimits();
        assertThat(checker.metLimit()).isFalse();
        assertThat(checker.getMessage()).isNull();
    }

    private void assertLimitMet(String userDn, String system, String queryLogic, String message) throws Exception {
        LimitChecker checker = new LimitChecker(limitProvider, tracker, userDn, system, queryLogic);
        checker.checkLimits();
        assertThat(checker.metLimit()).isTrue();
        assertThat(checker.getMessage()).isEqualTo(message);
    }
}
