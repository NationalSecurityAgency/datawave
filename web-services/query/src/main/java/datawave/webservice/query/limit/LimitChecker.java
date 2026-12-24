package datawave.webservice.query.limit;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Handles aggregating query totals and checking them against limits.
 */
class LimitChecker {

    private final LimitProvider limitProvider;
    private final ActiveQueryTracker activeQueryTracker;
    private final String userDn;
    private final String system;
    private final String queryLogic;

    private boolean metLimit;
    private String message;
    private List<String> distinctQueryLogics;

    /**
     * Create a new limit checker for a prospective query. The arguments are expected to already be normalized.
     *
     * @param limitProvider
     *            provides the configured limits
     * @param activeQueryTracker
     *            provides the totals of active queries
     * @param userDn
     *            the user DN
     * @param system
     *            the system
     * @param queryLogic
     *            the query logic
     */
    LimitChecker(LimitProvider limitProvider, ActiveQueryTracker activeQueryTracker, String userDn, String system, String queryLogic) {
        this.limitProvider = limitProvider;
        this.activeQueryTracker = activeQueryTracker;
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
        return metLimit;
    }

    /**
     * Return the message describing the limit that was met, if any.
     *
     * @return the message, or null if no limit was met
     */
    String getMessage() {
        return message;
    }

    /**
     * Check against any configured limits, and update whether a limit has been met.
     */
    void checkLimits() throws Exception {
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
    private void checkUserLimits() throws Exception {
        // If there are custom limits configured for the user, check against them. Otherwise, check against the default user limits.
        if (limitProvider.userHasCustomLimits(userDn)) {
            checkCustomUserLimits();
        } else {
            checkDefaultQueryLogicLimits();
        }
    }

    /**
     * Check against custom user limits.
     */
    private void checkCustomUserLimits() throws Exception {
        UserLimits userLimits = limitProvider.getUserLimits(userDn);
        Map<String,Integer> groupLimits;
        // If the user has custom query logic group limits, check query logic totals against them. Otherwise, check query logic totals against the default
        // query logic group limits.
        if (userLimits.overridesAnyGroupLimits()) {
            groupLimits = userLimits.getBestGroupLimits(queryLogic);
        } else {
            groupLimits = limitProvider.getBestGroupLimits(queryLogic);
        }

        checkUserLimits(groupLimits, userLimits.getQueryLimit());
    }

    /**
     * Check against the default user limit and query logic group limits.
     */
    private void checkDefaultQueryLogicLimits() throws Exception {
        Map<String,Integer> groupLimits = limitProvider.getBestGroupLimits(queryLogic);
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
    private void checkUserLimits(Map<String,Integer> groupLimits, int queryLimit) throws Exception {
        Set<String> queryLogics = new HashSet<>();
        int totalUserQueries = 0;

        // If groupsLimit is not empty, then we found one or more best-matching groups for the query logic.
        if (!groupLimits.isEmpty()) {
            // Create a set of limit checkers for each query logic group.
            Set<QueryLogicGroupLimitChecker> limitCheckers = getQueryLogicLimitCheckers(groupLimits);

            // Load the distinct query logics, and fetch all query logics that fall within the target groups.
            loadDistinctQueryLogics();
            limitCheckers.forEach(limitChecker -> queryLogics.addAll(limitChecker.matcher.getMatches(distinctQueryLogics)));

            // Fetch the total running queries for each query logic for the user.
            for (String queryLogic : queryLogics) {
                int totalQueriesForQueryLogic = activeQueryTracker.getTotalUserQueriesForQueryLogic(userDn, queryLogic);
                // Update each group limit checker with the total. If we met a limit after doing so, update our status and return early.
                for (QueryLogicGroupLimitChecker limitChecker : limitCheckers) {
                    limitChecker.incrementTotal(queryLogic, totalQueriesForQueryLogic);
                    if (limitChecker.limitMet()) {
                        this.metLimit = true;
                        this.message = "User '" + userDn + "' has reached limit of " + limitChecker.limit + " running queries for query logic group '"
                                        + limitChecker.group + "'";
                        return;
                    }
                }

                // Update the current total user queries, and check if we've met a limit. If so, update our status the return early.
                totalUserQueries += totalQueriesForQueryLogic;
                if (totalUserQueries >= queryLimit) {
                    this.metLimit = true;
                    this.message = "User '" + userDn + "' has reached limit of " + queryLimit + " running queries";
                    return;
                }
            }
        }

        // If we've reached this point, we did not meet any user limits configured for the query logic. Check if the total number of queries for the user
        // meets their max query limit. Pass in the query logics we already counted as well as the current total to avoid unnecessary scanning in Zookeeper.
        if (activeQueryTracker.totalUserQueriesMeetsLimit(userDn, queryLimit, queryLogics, totalUserQueries)) {
            this.metLimit = true;
            this.message = "User '" + userDn + "' has reached limit of " + queryLimit + " running queries";
        }
    }

    /**
     * Check if the system has met the limit for either the target query logic or their max query limit.
     */
    private void checkSystemLimits() throws Exception {
        Set<String> queryLogics = new HashSet<>();
        int totalSystemQueries = 0;
        int queryLimit = limitProvider.getDefaultSystemQueryLimit();

        // Check if any custom limits apply for the system.
        Optional<SystemLimits> optional = limitProvider.getSystemLimits(system);
        if (optional.isPresent()) {
            SystemLimits systemLimits = optional.get();
            // If so, update the system query limit to use the custom value.
            queryLimit = systemLimits.getQueryLimit();

            // If the system has any custom query logic group limits, check if the query logic applies to any of the groups.
            if (systemLimits.overridesAnyGroupLimits()) {
                Map<String,Integer> groupLimits = systemLimits.getBestGroupLimits(queryLogic);
                // If groupsLimit is not empty, then we found one or more best-matching groups for the query logic.
                if (!groupLimits.isEmpty()) {
                    // Create a set of limit checkers for each query logic group.
                    Set<QueryLogicGroupLimitChecker> limitCheckers = getQueryLogicLimitCheckers(groupLimits);

                    // Load the distinct query logics, and fetch all query logics that fall within the target groups.
                    loadDistinctQueryLogics();
                    limitCheckers.forEach(limitChecker -> queryLogics.addAll(limitChecker.matcher.getMatches(distinctQueryLogics)));

                    // Fetch the total running queries for each query logic for the system.
                    for (String queryLogic : queryLogics) {
                        int totalQueriesForQueryLogic = activeQueryTracker.getTotalSystemQueriesForQueryLogic(system, queryLogic);
                        // Update each group limit checker with the total. If we met a limit after doing so, update our status and return early.
                        for (QueryLogicGroupLimitChecker limitChecker : limitCheckers) {
                            limitChecker.incrementTotal(queryLogic, totalQueriesForQueryLogic);
                            if (limitChecker.limitMet()) {
                                this.metLimit = true;
                                this.message = "System '" + system + "' has reached limit of " + limitChecker.limit + " running queries for query logic group '"
                                                + limitChecker.group + "'";
                                return;
                            }
                        }

                        // If the system has a query limit, check if we've reached it.
                        if (queryLimit != QueryLimiterUtils.NO_LIMIT) {
                            // Update the current total system queries, and check if we've met a limit. If so, update our status the return early.
                            totalSystemQueries += totalQueriesForQueryLogic;
                            if (totalSystemQueries >= queryLimit) {
                                this.metLimit = true;
                                this.message = "System '" + system + "' has reached limit of " + queryLimit + " running queries";
                                return;
                            }
                        }
                    }
                }
            }
        }

        // If we've reached this point, we did not meet any system limits configured for the query logic. Check if the total number of queries for the
        // system meets their max query limit. Pass in the query logics we already counted as well as the current total to avoid unnecessary scanning in
        // Zookeeper.
        if (queryLimit != QueryLimiterUtils.NO_LIMIT) {
            if (activeQueryTracker.totalSystemQueriesMeetsLimit(system, queryLimit, queryLogics, totalSystemQueries)) {
                this.metLimit = true;
                this.message = "System '" + system + "' has reached limit of " + queryLimit + " running queries";
            }
        }
    }

    private Set<QueryLogicGroupLimitChecker> getQueryLogicLimitCheckers(Map<String,Integer> groupsToLimits) {
        Set<QueryLogicGroupLimitChecker> checkers = new HashSet<>();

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
     * Load the set of distinct query logics from Zookeeper if not yet loaded.
     */
    private void loadDistinctQueryLogics() {
        if (distinctQueryLogics == null) {
            distinctQueryLogics = activeQueryTracker.getDistinctQueryLogics();
        }
    }

    /**
     * Contains logic for making it easier to aggregate totals against a query logic group limit.
     */
    private static class QueryLogicGroupLimitChecker {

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

    }
}
