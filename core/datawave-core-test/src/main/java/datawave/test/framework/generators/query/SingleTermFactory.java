package datawave.test.framework.generators.query;

import java.util.ArrayList;
import java.util.List;

import datawave.test.framework.FieldMetadata;
import datawave.test.framework.generators.query.term.QueryTerm;

/**
 * Generates standalone queries for non-negated terms. The query planner determines whether a generated query needs a full-table scan and whether that scan is
 * allowed.
 */
public class SingleTermFactory implements QueryMetadataFactory {

    private final QueryTerm term;
    private List<FieldMetadata> fieldMetadata;

    public SingleTermFactory(QueryTerm term) {
        this.term = term;
        if (term.isNegated()) {
            throw new IllegalStateException("Negated single terms are not supported");
        }
    }

    public void setFieldMetadata(List<FieldMetadata> fieldMetadata) {
        this.fieldMetadata = fieldMetadata;
    }

    /**
     * Generate the list of {@link QueryMetadata} for the configured term and fields.
     *
     * @return a list of query metadata
     */
    @Override
    public List<QueryMetadata> getQueries() {
        List<QueryMetadata> metadata = new ArrayList<>();
        for (FieldMetadata field : fieldMetadata) {
            term.forEachEvaluation(field, () -> metadata.add(QueryMetadata.of(term.getQueryTerm(), term.getPlanTerm(), term.getEventIds())));
        }
        return metadata;
    }
}
