package datawave.webservice.query.limit;

import java.util.Objects;
import java.util.StringJoiner;

/**
 * Response originating from {@link QueryLimiterImpl}.
 */
public class QueryLimiterResponse {

    private static final QueryLimiterResponse NOT_MET_LIMIT_INSTANCE = new QueryLimiterResponse(false, null, null);

    public static QueryLimiterResponse hasNotMetLimit() {
        return NOT_MET_LIMIT_INSTANCE;
    }

    public static QueryLimiterResponse metLimit(String message) {
        return new QueryLimiterResponse(true, message);
    }

    public static QueryLimiterResponse metLimit(String message, LimitOwner limitOwner) {
        return new QueryLimiterResponse(true, message, limitOwner);
    }

    private final boolean metLimit;
    private final String message;
    private final LimitOwner limitOwner;

    public QueryLimiterResponse(boolean metLimit, String message) {
        this(metLimit, message, null);
    }

    public QueryLimiterResponse(boolean metLimit, String message, LimitOwner limitOwner) {
        this.metLimit = metLimit;
        this.message = message;
        // Rejections from callers that omit the owner retain the original query-limit error code.
        this.limitOwner = metLimit && limitOwner == null ? LimitOwner.USER : limitOwner;
    }

    public boolean metLimit() {
        return metLimit;
    }

    public String getMessage() {
        return message;
    }

    public LimitOwner getLimitOwner() {
        return limitOwner;
    }

    @Override
    public boolean equals(Object o) {
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        QueryLimiterResponse that = (QueryLimiterResponse) o;
        return metLimit == that.metLimit && Objects.equals(message, that.message) && limitOwner == that.limitOwner;
    }

    @Override
    public int hashCode() {
        return Objects.hash(metLimit, message, limitOwner);
    }

    @Override
    public String toString() {
        return new StringJoiner(", ", QueryLimiterResponse.class.getSimpleName() + "[", "]").add("metLimit=" + metLimit).add("message='" + message + "'")
                        .add("limitOwner=" + limitOwner).toString();
    }
}
