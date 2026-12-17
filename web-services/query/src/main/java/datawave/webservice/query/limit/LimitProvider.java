package datawave.webservice.query.limit;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import com.google.common.base.Preconditions;

class LimitProvider {

    private final QueryLogicGroupLimitProvider queryLogicGroupLimitProvider;
    private final UserLimitProvider userLimitProvider;
    private final SystemLimitProvider systemLimitProvider;

    public static LimitProvider of(QueryLimitConfiguration config) {
        Preconditions.checkNotNull(config, "Query limit configuration cannot be null");
        Preconditions.checkArgument(config.getDefaultUserQueryLimit() > 0, "Default user query limit must be greater than 0");
        Preconditions.checkArgument(config.getDefaultSystemQueryLimit() != 0, "Default system query limit must not be 0");
        Preconditions.checkArgument(config.getInternalCacheMaxSize() > 0, "Internal max cache size must be greater than 0");

        QueryLogicGroupLimitProvider queryLogicGroupLimitProvider = new QueryLogicGroupLimitProvider(config.getInternalCacheMaxSize(),
                        config.getQueryLogicGroupConfigs());
        UserLimitProvider userLimitProvider = new UserLimitProvider(config.getDefaultUserQueryLimit(), config.getInternalCacheMaxSize(),
                        config.getUserConfigs(), queryLogicGroupLimitProvider);
        SystemLimitProvider systemLimitProvider = new SystemLimitProvider(config.getDefaultSystemQueryLimit(), config.getInternalCacheMaxSize(),
                        config.getSystemConfigs(), queryLogicGroupLimitProvider);
        return new LimitProvider(queryLogicGroupLimitProvider, userLimitProvider, systemLimitProvider);
    }

    /**
     * Create a new {@link LimitProvider} from the given providers.
     *
     * @param queryLogicGroupLimitProvider
     *            the query logic group limit provider
     * @param userLimitProvider
     *            the user limit provider
     * @param systemLimitProvider
     *            the system limit provider
     */
    LimitProvider(QueryLogicGroupLimitProvider queryLogicGroupLimitProvider, UserLimitProvider userLimitProvider, SystemLimitProvider systemLimitProvider) {
        this.queryLogicGroupLimitProvider = queryLogicGroupLimitProvider;
        this.userLimitProvider = userLimitProvider;
        this.systemLimitProvider = systemLimitProvider;
    }

    public SystemLimitProvider getSystemLimitProvider() {
        return systemLimitProvider;
    }

    public boolean userHasCustomLimits(String userDn) {
        return userLimitProvider.hasCustomLimits(userDn);
    }

    public int getDefaultUserQueryLimit() {
        return userLimitProvider.getDefaultUserQueryLimit();
    }

    public UserLimits getUserLimits(String userDn) {
        return userLimitProvider.getCustomLimits(userDn);
    }

    public int getDefaultSystemQueryLimit() {
        return systemLimitProvider.getDefaultSystemQueryLimit();
    }

    public Optional<SystemLimits> getSystemLimits(String system) {
        return systemLimitProvider.getCustomLimits(system);
    }

    public Map<String,Integer> getBestGroupLimits(String queryLogic) {
        return queryLogicGroupLimitProvider.getBestGroupLimits(queryLogic);
    }

    public Map<String,Matcher> getGroupMatchers(Set<String> groups) {
        return queryLogicGroupLimitProvider.getGroupMatchers(groups);
    }

    public Set<String> getQueryLogicsForGroup(String group) {
        return queryLogicGroupLimitProvider.getQueryLogicsForGroup(group);
    }

    public void listenForQueryLogicUpdates(QueryLogicCache cache) {
        queryLogicGroupLimitProvider.initializeFrom(cache);
    }

    public void stopListeningForQueryLogicUpdates(QueryLogicCache cache) {
        queryLogicGroupLimitProvider.stopListeningTo(cache);
    }
}
