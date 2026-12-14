package datawave.webservice.query.limit;

import java.util.Map;
import java.util.Optional;
import java.util.Set;

import com.google.common.base.Preconditions;

public class LimitProvider {

    private final QueryLogicGroupLimitProvider queryLogicGroupLimitProvider;
    private final UserLimitProvider userLimitProvider;
    private final SystemLimitProvider systemLimitProvider;

    public LimitProvider(QueryLimitConfiguration config) {
        Preconditions.checkNotNull(config, "Query limit configuration cannot be null");
        Preconditions.checkArgument(config.getDefaultUserQueryLimit() > 0, "Default user query limit must be greater than 0");
        Preconditions.checkArgument(config.getDefaultSystemQueryLimit() != 0, "Default system query limit must not be 0");
        Preconditions.checkArgument(config.getInternalCacheMaxSize() > 0, "Internal max cache size must be greater than 0");

        this.queryLogicGroupLimitProvider = new QueryLogicGroupLimitProvider(config.getInternalCacheMaxSize(), config.getQueryLogicGroupConfigs());
        this.userLimitProvider = new UserLimitProvider(config.getDefaultUserQueryLimit(), config.getInternalCacheMaxSize(), config.getUserConfigs(),
                        queryLogicGroupLimitProvider);
        this.systemLimitProvider = new SystemLimitProvider(config.getDefaultSystemQueryLimit(), config.getInternalCacheMaxSize(), config.getSystemConfigs(),
                        queryLogicGroupLimitProvider);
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

    public boolean systemCountsAgainstUserLimit(String system) {
        return systemLimitProvider.countsAgainstUserLimit(system);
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
}
