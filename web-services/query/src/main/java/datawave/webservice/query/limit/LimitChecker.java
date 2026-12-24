package datawave.webservice.query.limit;

import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Handles aggregating query totals and checking them against limits.
 */
class LimitChecker {

    private final LimitProvider limitProvider;
    private final QueryCountsCache queryCountsCache;
    private final String userDn;
    private final String system;
    private final String queryLogic;

    private boolean metLimit;
    private String message;

    /**
     * Create a new limit checker for a prospective query. The arguments are expected to already be normalized.
     *
     * @param limitProvider
     *            provides the configured limits
     * @param queryCountsCache
     *            provides the current counts of active queries for users and systems
     * @param userDn
     *            the user DN
     * @param system
     *            the system
     * @param queryLogic
     *            the query logic
     */
    LimitChecker(LimitProvider limitProvider, QueryCountsCache queryCountsCache, String userDn, String system, String queryLogic) {
        this.limitProvider = limitProvider;
        this.queryCountsCache = queryCountsCache;
        this.userDn = userDn;
        this.system = system;
        this.queryLogic = queryLogic;
    }

    /**
     * Return whether a limit was met by the last call to {@link #checkLimits()}.
     *
     * @return true if a limit was met, or false otherwise
     */
    boolean metLimit() {
        return this.metLimit;
    }

    /**
     * Return the message describing the limit that was met, if any.
     *
     * @return the message, or null if no limit was met
     */
    String getMessage() {
        return this.message;
    }

    /**
     * Check against any configured limits, and update whether a limit has been met.
     */
    void checkLimits() {
        // Check against any configured user limits.
        checkUserLimits();
        if (metLimit) {
            return;
        }

        // If no limits were met, check against any system limits.
        checkSystemLimits();
    }

    /**
     * Check the limits configured for the user.
     */
    private void checkUserLimits() {
        // If there are custom limits configured for the user, check against them. Otherwise, check against the default user limits.
        if (limitProvider.userHasCustomLimits(this.userDn)) {
            checkCustomUserLimits();
        } else {
            checkDefaultQueryLogicLimits();
        }
    }

    /**
     * Check against custom user limits.
     */
    private void checkCustomUserLimits() {
        UserLimits userLimits = limitProvider.getUserLimits(this.userDn);
        Map<String,Integer> groupLimits;
        // If the user has custom query logic group limits, check query logic totals against them. Otherwise, check query logic totals against the default
        // query logic group limits.
        if (userLimits.overridesAnyGroupLimits()) {
            groupLimits = userLimits.getBestGroupLimits(this.queryLogic);
        } else {
            groupLimits = limitProvider.getBestGroupLimits(this.queryLogic);
        }

        checkUserLimits(groupLimits, userLimits.getQueryLimit());
    }

    /**
     * Check against the default user limit and query logic group limits.
     */
    private void checkDefaultQueryLogicLimits() {
        Map<String,Integer> groupLimits = limitProvider.getBestGroupLimits(this.queryLogic);
        checkUserLimits(groupLimits, limitProvider.getDefaultUserQueryLimit());
    }

    /**
     * Check if user has met the limit for either the target query logic or their max query limit.
     *
     * @param groupLimits
     *            the query logic group limits
     * @param queryLimit
     *            the max allowed queries
     */
    private void checkUserLimits(Map<String,Integer> groupLimits, int queryLimit) {
        // Check if the total user queries meets the limit.
        int totalUserQueries = queryCountsCache.getTotalUserQueries(this.userDn);
        if (totalUserQueries >= queryLimit) {
            this.metLimit = true;
            this.message = "User '" + this.userDn + "' has reached limit of " + queryLimit + " running queries";
            return;
        }

        // We're only interested in query logic group limits where the limit is less than or equal to the user's query limit. A greater group limit cannot be
        // met without first meeting the user's query limit.
        // @formatter:off
        groupLimits = groupLimits.entrySet().stream()
                        .filter(e -> e.getValue() <= queryLimit)
                        .collect(Collectors.toMap(
                                        Map.Entry::getKey,
                                        Map.Entry::getValue,
                                        (oldValue, newValue) -> oldValue,
                                        LinkedHashMap::new));
        // @formatter:on

        // If we have any query logic group limits to check, do so.
        if (!groupLimits.isEmpty()) {
            // Create a set of limit checkers for each query logic group. This set will be in order of lowest limit to highest.
            SortedSet<QueryLogicGroupLimitChecker> limitCheckers = getQueryLogicLimitCheckers(groupLimits);

            // Identify all query logics that fall within the target groups.
            Set<String> queryLogics = new HashSet<>();
            limitCheckers.forEach(limitChecker -> queryLogics.addAll(limitProvider.getQueryLogicsForGroup(limitChecker.group)));

            // Fetch the total running queries for each query logic for the user.
            for (String queryLogic : queryLogics) {
                int totalQueriesForQueryLogic = queryCountsCache.getTotalUserQueries(this.userDn, queryLogic);
                // Update each group limit checker with the total. If we met a limit after doing so, update our status and return early.
                for (QueryLogicGroupLimitChecker limitChecker : limitCheckers) {
                    limitChecker.incrementTotal(queryLogic, totalQueriesForQueryLogic);
                    if (limitChecker.limitMet()) {
                        this.metLimit = true;
                        this.message = "User '" + this.userDn + "' has reached limit of " + limitChecker.limit + " running queries for query logic group '"
                                        + limitChecker.group + "'";
                        return;
                    }
                }
            }
        }
    }

    /**
     * Check if the system has met the limit for either the target query logic or their max query limit.
     */
    private void checkSystemLimits() {
        int queryLimit;
        Map<String,Integer> groupLimits = null;

        // Check if custom limits were configured for the system.
        Optional<SystemLimits> optional = limitProvider.getSystemLimits(this.system);
        if (optional.isPresent()) {
            // If so, fetch the custom system query limit and any configured query logic group limits.
            SystemLimits systemLimits = optional.get();
            queryLimit = systemLimits.getQueryLimit();
            // Fetch any custom query logic group limits defined for the system for the query's logic.
            if (systemLimits.overridesAnyGroupLimits()) {
                Map<String,Integer> bestGroupLimits = systemLimits.getBestGroupLimits(this.queryLogic);
                if (!bestGroupLimits.isEmpty()) {
                    groupLimits = bestGroupLimits;
                }
            }
        } else {
            queryLimit = limitProvider.getDefaultSystemQueryLimit();
        }

        // If the system has a query limit, check if we've met it.
        if (queryLimit != QueryLimiterUtils.NO_LIMIT) {
            int totalSystemQueries = queryCountsCache.getTotalSystemQueries(this.system);
            // We've met the total system query limit. Update the status and return early.
            if (totalSystemQueries >= queryLimit) {
                this.metLimit = true;
                this.message = "System '" + this.system + "' has reached limit of " + queryLimit + " running queries";
                return;
            } else {
                // We're only interested in query logic group limits where the limit is less than or equal to the system's query limit. A greater group limit
                // cannot be met without first meeting the system's query limit.
                if (groupLimits != null) {
                    // @formatter:off
                    groupLimits = groupLimits.entrySet().stream()
                                    .filter(e -> e.getValue() <= queryLimit)
                                    .collect(Collectors.toMap(
                                                    Map.Entry::getKey,
                                                    Map.Entry::getValue,
                                                    (oldValue, newValue) -> oldValue,
                                                    LinkedHashMap::new));
                    // @formatter:on
                }
            }
        }

        // If we have any query logic group limits, check them.
        if (groupLimits != null && !groupLimits.isEmpty()) {
            // Create a set of limit checkers for each query logic group. This set will be in order of lowest limit to highest.
            SortedSet<QueryLogicGroupLimitChecker> limitCheckers = getQueryLogicLimitCheckers(groupLimits);

            // Identify all query logics that fall within the target groups.
            Set<String> queryLogics = new HashSet<>();
            limitCheckers.forEach(limitChecker -> queryLogics.addAll(limitProvider.getQueryLogicsForGroup(limitChecker.group)));

            // Fetch the total running queries for each query logic for the system.
            for (String queryLogic : queryLogics) {
                int totalQueriesForQueryLogic = queryCountsCache.getTotalSystemQueries(this.system, queryLogic);
                // Update each group limit checker with the total. If we met a limit after doing so, update our status and return early.
                for (QueryLogicGroupLimitChecker limitChecker : limitCheckers) {
                    limitChecker.incrementTotal(queryLogic, totalQueriesForQueryLogic);
                    if (limitChecker.limitMet()) {
                        this.metLimit = true;
                        this.message = "System '" + this.system + "' has reached limit of " + limitChecker.limit + " running queries for query logic group '"
                                        + limitChecker.group + "'";
                        return;
                    }
                }
            }
        }
    }

    /**
     * Return a set of {@link QueryLogicGroupLimitChecker} for the given groups to group limits map, in order of lowest limit to highest.
     *
     * @param groupsToLimits
     *            the groups to group limits map
     * @return a sorted set of limit checkers
     */
    private SortedSet<QueryLogicGroupLimitChecker> getQueryLogicLimitCheckers(Map<String,Integer> groupsToLimits) {
        SortedSet<QueryLogicGroupLimitChecker> checkers = new TreeSet<>();

        // If any relevant groups were found, include any other query logics that match against at least one of the relevant groups.
        // We track query logics that we have seen before (on this system and others) in Zookeeper.
        Set<String> groups = groupsToLimits.keySet();
        Map<String,Matcher> groupMatchers = limitProvider.getGroupMatchers(groups);
        for (String group : groups) {
            checkers.add(new QueryLogicGroupLimitChecker(group, groupMatchers.get(group), groupsToLimits.get(group)));
        }

        return checkers;
    }

    /**
     * Contains logic for making it easier to aggregate totals against a query logic group limit. If sorted, {@link QueryLogicGroupLimitChecker} will be sorted
     * by the limit in ascending order, and then the group name.
     */
    private static class QueryLogicGroupLimitChecker implements Comparable<QueryLogicGroupLimitChecker> {

        private final String group;
        private final Matcher matcher;
        private final int limit;
        private int total;

        private QueryLogicGroupLimitChecker(String group, Matcher matcher, int limit) {
            this.group = group;
            this.matcher = matcher;
            this.limit = limit;
        }

        public boolean matches(String queryLogic) {
            return matcher.matches(queryLogic);
        }

        public void incrementTotal(String queryLogic, int total) {
            if (matches(queryLogic)) {
                this.total = this.total + total;
            }
        }

        public boolean limitMet() {
            return total >= limit;
        }

        @Override
        public int compareTo(QueryLogicGroupLimitChecker other) {
            int result = Objects.compare(this.limit, other.limit, Comparator.naturalOrder());

            if (result == 0) {
                result = Objects.compare(this.group, other.group, Comparator.naturalOrder());
            }

            return result;
        }
    }
}
