package datawave.annotation.projection;

/**
 * Lets the caller enforce resource limits while preparing annotation properties and projecting fields. The caller supplies one implementation backed by the
 * annotation's shared budget; {@link ProjectionEvaluationState} and {@link AnnotationProjector} invoke it before the work described by each method.
 * <p>
 * Each method must throw if the requested work would exceed its limit. Budget exceptions propagate unchanged. Projection does not reset counters or refund work
 * when the consumer removes duplicate fields or discards output.
 */
public interface ProjectionWorkGuard {
    /**
     * Counts property traversal before entering an annotation, source, segment or value object, attempting a lookup, or enumerating wildcard children. Missing
     * properties and out-of-range array indexes still consume lookup work.
     *
     * @param additionalSteps
     *            the number of traversal steps to add to the annotation's cumulative work
     */
    void incrementSelectorSteps(long additionalSteps);

    /**
     * Counts one field after formatting and blank omission, before constructing its {@link ProjectedField} and invoking the consumer. Repeated equal fields
     * each count once, even when the consumer later removes duplicates or chooses not to store them.
     */
    void incrementCandidateCount();

    /**
     * Checks the total proposed length of one temporary string, or a conservative upper bound, before appending composed text or rendering a number. This also
     * checks existing strings and map keys while the property view is copied. The length is measured in UTF-16 code units, as returned by
     * {@link String#length()}; it is not an incremental append size or a cumulative counter. The caller separately enforces its UTF-8 payload and field-length
     * policies, including any WARN or DROP behavior.
     *
     * @param prospectiveLength
     *            the total proposed length or a conservative upper bound for this temporary string
     */
    void checkTemporaryStringLength(long prospectiveLength);

    /**
     * Counts one object, array or scalar in the annotation property view before allocating its representation. The implementation checks both the cumulative
     * node count and the container nesting limit.
     *
     * @param containerDepth
     *            the container depth, with the root annotation object at one; a scalar uses the depth of its containing object or array
     */
    void incrementTreeNodeCount(int containerDepth);
}
