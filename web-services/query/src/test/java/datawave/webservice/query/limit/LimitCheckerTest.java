package datawave.webservice.query.limit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

/**
 * Tests for {@link LimitChecker}, using mocked limit providers and query counts.
 */
@DisplayName("LimitChecker")
@ExtendWith(MockitoExtension.class)
class LimitCheckerTest {

    private static final String userA = "cn=testusera, c=us";
    private static final String system1 = "SYSTEM-01";
    private static final String tldQueryLogic = "TLDQueryLogic";
    private static final String eventQueryLogic = "EventQueryLogic";
    private static final String luceneTldQueryLogic = "LuceneTLDQueryLogic";

    private static final String tldGroup = "TLD";
    private static final String eventGroup = "EVENT";

    private static final int DEFAULT_USER_QUERY_LIMIT = 10;

    @Mock
    private QueryLogicGroupLimitProvider queryLogicGroupLimitProvider;

    @Mock
    private UserLimitProvider userLimitProvider;

    @Mock
    private SystemLimitProvider systemLimitProvider;

    @Mock
    private QueryCountsCache queryCountsCache;

    /**
     * The matchers for the groups stubbed via {@link #givenGroup(String, String...)}.
     */
    private final Map<String,Matcher> groupMatchers = new HashMap<>();

    private LimitChecker limitChecker;

    @BeforeEach
    void setUp() {
        // By default, use a default user limit, and no default system limit. Not every test reaches these, so the stubs are lenient.
        lenient().when(userLimitProvider.getDefaultUserQueryLimit()).thenReturn(DEFAULT_USER_QUERY_LIMIT);
        lenient().when(systemLimitProvider.getDefaultSystemQueryLimit()).thenReturn(QueryLimiterUtils.NO_LIMIT);

        LimitProvider limitProvider = new LimitProvider(queryLogicGroupLimitProvider, userLimitProvider, systemLimitProvider);
        limitChecker = new LimitChecker(limitProvider, queryCountsCache, userA, system1, tldQueryLogic);
    }

    @DisplayName("reports no limit met before limits are checked")
    @Test
    void noLimitMetBeforeCheck() {
        assertThat(limitChecker.metLimit()).isFalse();
        assertThat(limitChecker.getMessage()).isNull();
    }

    @DisplayName("reports no limit met when no queries are active")
    @Test
    void noActiveQueries() {
        limitChecker.checkLimits();

        assertLimitNotMet();
    }

    /**
     * Tests for the default user limits, used when the user has no custom limits.
     */
    @DisplayName("for users without custom limits")
    @Nested
    class DefaultUserLimits {

        @DisplayName("does not report a limit met when the user's total queries are below the default user limit")
        @Test
        void belowDefaultUserLimit() {
            givenUserQueries(DEFAULT_USER_QUERY_LIMIT - 1);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }

        @DisplayName("reports a limit met when the user's total queries equal the default user limit")
        @Test
        void equalToDefaultUserLimit() {
            givenUserQueries(DEFAULT_USER_QUERY_LIMIT);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 10 running queries");
        }

        @DisplayName("reports a limit met when the user's total queries exceed the default user limit")
        @Test
        void aboveDefaultUserLimit() {
            givenUserQueries(DEFAULT_USER_QUERY_LIMIT + 1);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 10 running queries");
        }

        @DisplayName("reports a limit met when the user's queries for a group meet the default group limit")
        @Test
        void defaultGroupLimitMet() {
            givenDefaultGroupLimits(Map.of(tldGroup, 3));
            givenGroup(tldGroup, tldQueryLogic);
            givenUserQueries(3);
            givenUserQueries(tldQueryLogic, 3);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");
        }

        @DisplayName("does not report a limit met when the user's queries for a group are below the default group limit")
        @Test
        void belowDefaultGroupLimit() {
            givenDefaultGroupLimits(Map.of(tldGroup, 3));
            givenGroup(tldGroup, tldQueryLogic);
            givenUserQueries(2);
            givenUserQueries(tldQueryLogic, 2);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }
    }

    /**
     * Tests for custom user limits.
     */
    @DisplayName("for users with custom limits")
    @Nested
    class CustomUserLimits {

        private UserLimits userLimits;

        @BeforeEach
        void setUp() {
            userLimits = mock(UserLimits.class);
            when(userLimitProvider.hasCustomLimits(userA)).thenReturn(true);
            when(userLimitProvider.getCustomLimits(userA)).thenReturn(userLimits);
        }

        @DisplayName("reports a limit met when the user's total queries meet the custom user limit")
        @Test
        void customUserLimitMet() {
            when(userLimits.getQueryLimit()).thenReturn(5);
            givenUserQueries(5);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 5 running queries");
            verify(userLimitProvider, never()).getDefaultUserQueryLimit();
        }

        @DisplayName("does not report a limit met when the user's total queries are below the custom user limit")
        @Test
        void belowCustomUserLimit() {
            // The custom limit is higher than the default limit, and should be used instead.
            when(userLimits.getQueryLimit()).thenReturn(DEFAULT_USER_QUERY_LIMIT + 5);
            givenUserQueries(DEFAULT_USER_QUERY_LIMIT);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }

        @DisplayName("checks the user's custom group limits when the user overrides any group limits")
        @Test
        void customGroupLimitMet() {
            when(userLimits.getQueryLimit()).thenReturn(DEFAULT_USER_QUERY_LIMIT);
            when(userLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(userLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of(tldGroup, 2));
            givenGroup(tldGroup, tldQueryLogic);
            givenUserQueries(2);
            givenUserQueries(tldQueryLogic, 2);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 2 running queries for query logic group 'TLD'");
            verify(queryLogicGroupLimitProvider, never()).getBestGroupLimits(anyString());
        }

        @DisplayName("checks the default group limits when the user does not override any group limits")
        @Test
        void defaultGroupLimitMet() {
            when(userLimits.getQueryLimit()).thenReturn(DEFAULT_USER_QUERY_LIMIT);
            when(userLimits.overridesAnyGroupLimits()).thenReturn(false);
            givenDefaultGroupLimits(Map.of(tldGroup, 3));
            givenGroup(tldGroup, tldQueryLogic);
            givenUserQueries(3);
            givenUserQueries(tldQueryLogic, 3);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");
            verify(userLimits, never()).getBestGroupLimits(anyString());
        }
    }

    /**
     * Tests for how user query logic group limits are evaluated.
     */
    @DisplayName("for user query logic group limits")
    @Nested
    class UserGroupLimits {

        @DisplayName("ignores group limits greater than the user limit")
        @Test
        void ignoresGroupLimitsAboveUserLimit() {
            givenDefaultGroupLimits(Map.of(tldGroup, DEFAULT_USER_QUERY_LIMIT + 1));
            givenUserQueries(DEFAULT_USER_QUERY_LIMIT - 1);

            limitChecker.checkLimits();

            assertLimitNotMet();
            verify(queryLogicGroupLimitProvider, never()).getGroupMatchers(any());
            verify(queryCountsCache, never()).getTotalUserQueries(anyString(), anyString());
        }

        @DisplayName("sums the user's queries across all query logics in a group")
        @Test
        void sumsQueriesAcrossQueryLogicsInGroup() {
            givenDefaultGroupLimits(Map.of(tldGroup, 3));
            givenGroup(tldGroup, tldQueryLogic, luceneTldQueryLogic);
            givenUserQueries(3);
            givenUserQueries(tldQueryLogic, 2);
            givenUserQueries(luceneTldQueryLogic, 1);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 3 running queries for query logic group 'TLD'");
        }

        @DisplayName("does not count queries for query logics outside of a group towards the group's limit")
        @Test
        void doesNotCountQueryLogicsOutsideGroup() {
            givenDefaultGroupLimits(Map.of(tldGroup, 2, eventGroup, 4));
            givenGroup(tldGroup, tldQueryLogic);
            givenGroup(eventGroup, eventQueryLogic);
            givenUserQueries(4);
            givenUserQueries(tldQueryLogic, 1);
            givenUserQueries(eventQueryLogic, 3);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }

        @DisplayName("reports the group with the lowest limit when several group limits are met")
        @Test
        void reportsLowestGroupLimit() {
            givenDefaultGroupLimits(Map.of(eventGroup, 3, tldGroup, 2));
            givenGroup(tldGroup, tldQueryLogic);
            givenGroup(eventGroup, tldQueryLogic);
            givenUserQueries(3);
            givenUserQueries(tldQueryLogic, 3);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 2 running queries for query logic group 'TLD'");
        }

        @DisplayName("reports the group whose name sorts first when several group limits with the same limit are met")
        @Test
        void reportsFirstGroupByNameForEqualLimits() {
            givenDefaultGroupLimits(Map.of(tldGroup, 2, eventGroup, 2));
            givenGroup(tldGroup, tldQueryLogic);
            givenGroup(eventGroup, tldQueryLogic);
            givenUserQueries(2);
            givenUserQueries(tldQueryLogic, 2);

            limitChecker.checkLimits();

            assertLimitMet("User 'cn=testusera, c=us' has reached limit of 2 running queries for query logic group 'EVENT'");
        }
    }

    /**
     * Tests for the default system limit, used when the system has no custom limits.
     */
    @DisplayName("for systems without custom limits")
    @Nested
    class DefaultSystemLimits {

        @DisplayName("reports a limit met when the system's total queries meet the default system limit")
        @Test
        void defaultSystemLimitMet() {
            when(systemLimitProvider.getDefaultSystemQueryLimit()).thenReturn(5);
            givenSystemQueries(5);

            limitChecker.checkLimits();

            assertLimitMet("System 'SYSTEM-01' has reached limit of 5 running queries");
        }

        @DisplayName("does not report a limit met when the system's total queries are below the default system limit")
        @Test
        void belowDefaultSystemLimit() {
            when(systemLimitProvider.getDefaultSystemQueryLimit()).thenReturn(5);
            givenSystemQueries(4);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }

        @DisplayName("does not check the system's total queries when there is no default system limit")
        @Test
        void noDefaultSystemLimit() {
            limitChecker.checkLimits();

            assertLimitNotMet();
            verify(queryCountsCache, never()).getTotalSystemQueries(anyString());
        }

        @DisplayName("does not check group limits for the system")
        @Test
        void doesNotCheckGroupLimits() {
            when(systemLimitProvider.getDefaultSystemQueryLimit()).thenReturn(5);
            givenSystemQueries(4);

            limitChecker.checkLimits();

            assertLimitNotMet();
            verify(queryCountsCache, never()).getTotalSystemQueries(anyString(), anyString());
        }
    }

    /**
     * Tests for custom system limits.
     */
    @DisplayName("for systems with custom limits")
    @Nested
    class CustomSystemLimits {

        private SystemLimits systemLimits;

        @BeforeEach
        void setUp() {
            systemLimits = mock(SystemLimits.class);
            when(systemLimitProvider.getCustomLimits(system1)).thenReturn(Optional.of(systemLimits));
        }

        @DisplayName("reports a limit met when the system's total queries meet the custom system limit")
        @Test
        void customSystemLimitMet() {
            when(systemLimits.getQueryLimit()).thenReturn(5);
            givenSystemQueries(5);

            limitChecker.checkLimits();

            assertLimitMet("System 'SYSTEM-01' has reached limit of 5 running queries");
            verify(systemLimitProvider, never()).getDefaultSystemQueryLimit();
        }

        @DisplayName("does not report a limit met when the system's total queries are below the custom system limit")
        @Test
        void belowCustomSystemLimit() {
            when(systemLimits.getQueryLimit()).thenReturn(5);
            givenSystemQueries(4);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }

        @DisplayName("reports a limit met when the system's queries for a group meet the system's custom group limit")
        @Test
        void customGroupLimitMet() {
            when(systemLimits.getQueryLimit()).thenReturn(10);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(systemLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of(tldGroup, 3));
            givenGroup(tldGroup, tldQueryLogic, luceneTldQueryLogic);
            givenSystemQueries(3);
            givenSystemQueries(tldQueryLogic, 2);
            givenSystemQueries(luceneTldQueryLogic, 1);

            limitChecker.checkLimits();

            assertLimitMet("System 'SYSTEM-01' has reached limit of 3 running queries for query logic group 'TLD'");
        }

        @DisplayName("does not report a limit met when the system's queries for a group are below the system's custom group limit")
        @Test
        void belowCustomGroupLimit() {
            when(systemLimits.getQueryLimit()).thenReturn(10);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(systemLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of(tldGroup, 3));
            givenGroup(tldGroup, tldQueryLogic);
            givenSystemQueries(2);
            givenSystemQueries(tldQueryLogic, 2);

            limitChecker.checkLimits();

            assertLimitNotMet();
        }

        @DisplayName("does not check group limits when the system has no group limits for the query logic")
        @Test
        void noGroupLimitsForQueryLogic() {
            when(systemLimits.getQueryLimit()).thenReturn(10);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(systemLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of());
            givenSystemQueries(2);

            limitChecker.checkLimits();

            assertLimitNotMet();
            verify(queryLogicGroupLimitProvider, never()).getGroupMatchers(any());
        }

        @DisplayName("does not check group limits when the system does not override any group limits")
        @Test
        void noGroupLimitOverrides() {
            when(systemLimits.getQueryLimit()).thenReturn(10);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(false);
            givenSystemQueries(2);

            limitChecker.checkLimits();

            assertLimitNotMet();
            verify(systemLimits, never()).getBestGroupLimits(anyString());
            verify(queryLogicGroupLimitProvider, never()).getGroupMatchers(any());
        }

        @DisplayName("ignores group limits greater than the custom system limit")
        @Test
        void ignoresGroupLimitsAboveSystemLimit() {
            when(systemLimits.getQueryLimit()).thenReturn(5);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(systemLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of(tldGroup, 6));
            givenSystemQueries(4);

            limitChecker.checkLimits();

            assertLimitNotMet();
            verify(queryLogicGroupLimitProvider, never()).getGroupMatchers(any());
        }

        @DisplayName("checks group limits when the system has no query limit")
        @Test
        void checksGroupLimitsWithoutSystemLimit() {
            when(systemLimits.getQueryLimit()).thenReturn(QueryLimiterUtils.NO_LIMIT);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(systemLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of(tldGroup, 2));
            givenGroup(tldGroup, tldQueryLogic);
            givenSystemQueries(tldQueryLogic, 2);

            limitChecker.checkLimits();

            assertLimitMet("System 'SYSTEM-01' has reached limit of 2 running queries for query logic group 'TLD'");
            verify(queryCountsCache, never()).getTotalSystemQueries(anyString());
        }

        @DisplayName("reports the group with the lowest limit when several group limits are met")
        @Test
        void reportsLowestGroupLimit() {
            when(systemLimits.getQueryLimit()).thenReturn(10);
            when(systemLimits.overridesAnyGroupLimits()).thenReturn(true);
            when(systemLimits.getBestGroupLimits(tldQueryLogic)).thenReturn(Map.of(eventGroup, 3, tldGroup, 2));
            givenGroup(tldGroup, tldQueryLogic);
            givenGroup(eventGroup, tldQueryLogic);
            givenSystemQueries(3);
            givenSystemQueries(tldQueryLogic, 3);

            limitChecker.checkLimits();

            assertLimitMet("System 'SYSTEM-01' has reached limit of 2 running queries for query logic group 'TLD'");
        }
    }

    private void givenUserQueries(int total) {
        when(queryCountsCache.getTotalUserQueries(userA)).thenReturn(total);
    }

    private void givenUserQueries(String queryLogic, int total) {
        when(queryCountsCache.getTotalUserQueries(userA, queryLogic)).thenReturn(total);
    }

    private void givenSystemQueries(int total) {
        when(queryCountsCache.getTotalSystemQueries(system1)).thenReturn(total);
    }

    private void givenSystemQueries(String queryLogic, int total) {
        when(queryCountsCache.getTotalSystemQueries(system1, queryLogic)).thenReturn(total);
    }

    private void givenDefaultGroupLimits(Map<String,Integer> groupLimits) {
        when(queryLogicGroupLimitProvider.getBestGroupLimits(tldQueryLogic)).thenReturn(groupLimits);
    }

    /**
     * Stub the given group to contain the given query logics, and to match only them.
     */
    private void givenGroup(String group, String... queryLogics) {
        Set<String> members = Set.of(queryLogics);
        Matcher matcher = mock(Matcher.class);
        lenient().when(matcher.matches(anyString())).thenAnswer(invocation -> members.contains(invocation.<String> getArgument(0)));
        groupMatchers.put(group, matcher);
        lenient().when(queryLogicGroupLimitProvider.getQueryLogicsForGroup(group)).thenReturn(members);
        lenient().when(queryLogicGroupLimitProvider.getGroupMatchers(any())).thenReturn(groupMatchers);
    }

    private void assertLimitMet(String message) {
        assertThat(limitChecker.metLimit()).isTrue();
        assertThat(limitChecker.getMessage()).isEqualTo(message);
    }

    private void assertLimitNotMet() {
        assertThat(limitChecker.metLimit()).isFalse();
        assertThat(limitChecker.getMessage()).isNull();
    }
}
