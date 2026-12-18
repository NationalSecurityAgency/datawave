package datawave.test.framework.generators.query.term;

/**
 * Builds {@code filter:isNotNull(FIELD)} using the field's presence ids. It needs an index anchor elsewhere in the query when full-table scans are disabled.
 */
public class IsNotNullTerm extends ValueIndependentQueryTerm {

    @Override
    protected void apply() {
        this.queryTerm = "filter:isNotNull(" + metadata.getNormalizedFieldName() + ")";
        this.planTerm = "!(" + metadata.getNormalizedFieldName() + " == null)";
        this.eventIds = metadata.getEventIds();
    }
}
