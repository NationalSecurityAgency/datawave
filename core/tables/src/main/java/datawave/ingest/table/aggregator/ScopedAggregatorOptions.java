package datawave.ingest.table.aggregator;

import java.util.HashMap;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;

/**
 * Separates column-to-class mappings from options scoped to those columns. Used by both table iterators and ingest reducers.
 *
 * For example, an iterator option map can retain at most two UIDs for UUID and disable UID retention for other fields:
 *
 * <pre>
 * UUID=datawave.ingest.table.aggregator.GlobalIndexUidAggregator
 * options.UUID.maxUids=2
 * *=datawave.ingest.table.aggregator.GlobalIndexUidAggregator
 * options.*.maxUids=0
 * </pre>
 *
 * Each scope requires its own column-to-class mapping. Names beginning with {@code options.} are reserved for scoped settings. These entries are table
 * properties under {@code table.iterator.<scope>.<iteratorName>.opt.}; ingest reads the {@code minc} properties, while compactions use their respective scopes.
 */
public final class ScopedAggregatorOptions {
    public static final String PREFIX = "options.";
    public static final String MAX_UIDS = "maxUids";

    private ScopedAggregatorOptions() {}

    /**
     * Group options by the longest declared column prefix. Column names can contain dots, so an option cannot be split at the first dot after {@code options.}.
     * For example, if both {@code FIELD} and {@code FIELD.SUB} are declared, {@code options.FIELD.SUB.maxUids} configures {@code FIELD.SUB}.
     *
     * @param options
     *            column-to-class mappings and {@code options.<column>.<name>} entries
     * @return aggregator options keyed by their declared column mapping
     */
    public static Map<String,Map<String,String>> parse(Map<String,String> options) {
        Map<String,Map<String,String>> scoped = new HashMap<>();
        for (String column : options.keySet()) {
            if (!column.startsWith(PREFIX)) {
                scoped.put(column, new HashMap<>());
            }
        }
        for (Entry<String,String> option : options.entrySet()) {
            if (!option.getKey().startsWith(PREFIX)) {
                continue;
            }
            String matchingColumn = findLongestMatchingColumn(option.getKey(), scoped.keySet());
            if (matchingColumn == null) {
                throw new IllegalArgumentException("Unknown aggregator option scope: " + option.getKey());
            }
            String name = option.getKey().substring(PREFIX.length() + matchingColumn.length() + 1);
            if (name.isEmpty()) {
                throw new IllegalArgumentException("Missing aggregator option name: " + option.getKey());
            }
            scoped.get(matchingColumn).put(name, option.getValue());
        }
        return scoped;
    }

    private static String findLongestMatchingColumn(String optionKey, Set<String> declaredColumns) {
        String longestMatch = null;
        for (String column : declaredColumns) {
            if (!optionKey.startsWith(PREFIX + column + ".")) {
                continue;
            }
            if (longestMatch == null || column.length() > longestMatch.length()) {
                longestMatch = column;
            }
        }
        return longestMatch;
    }

    /**
     * Configure a nested aggregator without initializing a standalone Accumulo iterator. The supplied options are copied before the hook runs. For UID
     * aggregators, {@code maxUids} is validated and removed from the hook's input, then assigned to the existing limit field after the hook succeeds. Rejected
     * configuration therefore leaves the UID limit unchanged.
     *
     * @param aggregator
     *            instantiated aggregator
     * @param options
     *            options for this aggregator
     */
    public static void configure(Object aggregator, Map<String,String> options) {
        if (aggregator instanceof PropogatingCombiner) {
            Map<String,String> combinerOptions = new HashMap<>(options);
            Integer maxUids = null;
            if (aggregator instanceof GlobalIndexUidAggregator && combinerOptions.containsKey(MAX_UIDS)) {
                maxUids = parseMaxUids(combinerOptions.remove(MAX_UIDS));
            }
            ((PropogatingCombiner) aggregator).configure(combinerOptions);
            if (maxUids != null) {
                // Legacy UID aggregators expose their limit directly. Configure it here so the same
                // existing aggregation implementation is used during ingest and compaction.
                ((GlobalIndexUidAggregator) aggregator).maxUids = maxUids;
            }
        } else if (!options.isEmpty()) {
            throw new IllegalArgumentException("Scoped options require a PropogatingCombiner: " + aggregator.getClass().getName());
        }
    }

    private static int parseMaxUids(String value) {
        try {
            int max = Integer.parseInt(value);
            if (max < 0) {
                throw new IllegalArgumentException(MAX_UIDS + " must be non-negative: " + value);
            }
            return max;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(MAX_UIDS + " must be a non-negative integer: " + value, e);
        }
    }
}
