package datawave.webservice.query.limit;

import java.util.regex.Pattern;

import com.google.common.base.Preconditions;

/**
 * Utility functions and constants for the query limiter feature.
 */
final class QueryLimiterUtils {

    /**
     * The shared namespace for nodes created by {@link ActiveQueryTracker} in Zookeeper.
     */
    public static final String ZOOKEEPER_NAMESPACE = "ActiveQueries";

    /**
     * The root path for distinct query logics in Zookeeper.
     */
    public static final String QUERY_LOGICS_ROOT_PATH = "/queryLogics";

    /**
     * The root path for active queries.
     */
    public static final String QUERIES_ROOT_PATH = "/queries";

    /**
     * Configuration files may specify a single asterisk to use as a wildcard pattern.
     */
    public static final String SIMPLE_WILDCARD = "*";

    /**
     * Matches against regex patterns that consist of {@code *} or any combination that results in a wildcard pattern.
     */

    public static final Pattern wildcardOnlyPattern = Pattern.compile("^\\*$|^(\\.\\*)+$");

    /**
     * Indicates no limit when used as a system query limit.
     */
    public static final int NO_LIMIT = -1;

    /**
     * The default system to use if a null or blank system is supplied by a user.
     */
    public static final String EMPTY_SYSTEM_FROM = "EMPTY_SYSTEM_FROM";

    /**
     * Return the query ID trimmed.
     *
     * @param queryId
     * @return
     */
    public static String normalizeQueryId(String queryId) {
        Preconditions.checkArgument(queryId != null && !queryId.isBlank(), "queryId cannot be null or blank");
        return queryId.trim();
    }

    /**
     * Return the userDn trimmed and cast to lower case.
     *
     * @param userDn
     *            the user DN
     * @return the normalized value
     * @throws java.lang.IllegalArgumentException
     *             if the user DN is null or blank
     */
    public static String normalizeUserDn(String userDn) {
        Preconditions.checkArgument(userDn != null && !userDn.isBlank(), "userDn cannot be null or blank");
        return userDn.trim().toLowerCase();
    }

    /**
     * Return the system trimmed if it is not blank, or the default system {@value #EMPTY_SYSTEM_FROM} if it is null or blank.
     *
     * @param system
     *            the system
     * @return the normalized value
     */
    public static String normalizeSystem(String system) {
        return (system == null || system.isBlank()) ? EMPTY_SYSTEM_FROM : system.trim();
    }

    /**
     * Return the query logic trimmed.
     *
     * @param queryLogic
     *            the query logic
     * @return the normalized value
     * @throws java.lang.IllegalArgumentException
     *             if the query logic is null or blank
     */
    public static String normalizeQueryLogic(String queryLogic) {
        Preconditions.checkArgument(queryLogic != null && !queryLogic.isBlank(), "queryLogic cannot be null or blank");
        return queryLogic.trim();
    }

    /**
     * Do not allow this class to be instantiated.
     */
    private QueryLimiterUtils() {
        throw new UnsupportedOperationException();
    }
}
