package datawave.query.jexl.functions;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.log4j.Logger;

import com.google.common.collect.ArrayListMultimap;
import com.google.common.collect.ListMultimap;
import com.google.common.collect.Lists;

import datawave.ingest.protobuf.TermWeightPosition;
import datawave.query.jexl.JexlASTHelper;
import datawave.query.jexl.functions.TermFrequencyList.Zone;
import datawave.query.postprocessing.tf.TermOffsetMap;

/**
 * An abstract class to for the ordered and unordered content evaluators.
 */
public abstract class ContentFunctionEvaluator {
    private static final Logger log = Logger.getLogger(ContentFunctionEvaluator.class);
    protected static final int DEFAULT_MAX_SCORE = TermWeightPosition.positionScoreToTermWeightScore(Float.NEGATIVE_INFINITY);

    protected final Set<String> fields;
    protected final int distance;
    protected final String[] terms;
    protected final TermOffsetMap termOffsetMap;
    protected final boolean canProcess;
    protected final int maxScore;
    protected Set<String> eventIds;

    public ContentFunctionEvaluator(Set<String> fields, int distance, float maxScore, TermOffsetMap termOffsetMap, String... terms) {
        this.fields = fields != null ? fields : Collections.emptySet(); // null and empty both indicate all fields should be evaluated.
        this.distance = distance;
        this.maxScore = TermWeightPosition.positionScoreToTermWeightScore(maxScore);
        this.termOffsetMap = termOffsetMap;
        this.terms = terms;

        this.canProcess = initialize();
    }

    /**
     * Is a path computable. This is used at various stages to fail-fast.
     *
     * @return true if computable, false otherwise
     */
    protected boolean computable() {
        return canProcess;
    }

    /**
     * Validate the arguments.
     *
     * @param distance
     *            the distance
     * @param termOffsetMap
     *            a TermOffsetMap
     * @param terms
     *            an array of terms
     * @return true if the arguments are valid
     */
    protected boolean isValidArguments(int distance, TermOffsetMap termOffsetMap, String[] terms) {
        return termOffsetMap != null && distance >= 0 && terms.length >= 2;
    }

    /**
     * Evaluate the function based on the list of offset lists. The lists are expected to be ordered, and there is one offset list per term.
     *
     * @param field
     *            the field where the offsets were found
     * @param eventId
     *            the event id (see @TermFrequencyList.getEventId(Key))
     * @param offsets
     *            the offset lists
     * @return List of offset matching the query, often just the first match for efficiency
     */
    protected abstract boolean evaluate(String field, String eventId, List<List<TermWeightPosition>> offsets);

    /**
     * Validate and initialize this class. This will validate the arguments and setup other members.
     *
     * @return true if valid, false if not valid.
     */
    protected boolean initialize() {
        if (log.isTraceEnabled()) {
            StringBuilder sb = new StringBuilder();
            sb.append("Distance: ").append(distance);
            sb.append(", termOffsetMap: ").append((termOffsetMap == null) ? "null" : termOffsetMap.toString());
            sb.append(", terms: ").append(Arrays.toString(terms));

            log.trace(sb.toString());
        }

        // Make sure we have at least two terms and that our distance is capable of occurring
        // i.e. impossible to find a phrase where 3 terms exist within 1 position, must be at least 2 in this case.
        if (!isValidArguments(distance, termOffsetMap, terms)) {
            if (log.isTraceEnabled()) {
                log.trace("Failing within() because of bad arguments");
                log.trace(distance + " " + ((termOffsetMap == null) ? "null" : termOffsetMap.toString()) + " " + Arrays.toString(terms));
            }
            return false;
        }

        List<Set<String>> eventsByTerm = new ArrayList<>(terms.length);
        Set<String> smallest = null;
        for (String term : terms) {
            if (term == null) {
                if (log.isTraceEnabled()) {
                    log.trace("Failing process() because of a null term");
                }
                return false;
            }

            TermFrequencyList tfList = termOffsetMap.getTermFrequencyList(term);

            if (tfList == null) {
                if (log.isTraceEnabled()) {
                    log.trace("Failing process() because of a null offset list for " + term);
                }
                return false;
            }
            if (tfList.fetchOffsets().isEmpty()) {
                if (log.isTraceEnabled()) {
                    log.trace("Failing process() because of an empty offset list for " + term);
                }
                return false;
            }

            Set<String> events = tfList.eventIds();
            if (events.isEmpty()) {
                return false;
            }
            eventsByTerm.add(events);
            if (smallest == null || events.size() < smallest.size()) {
                smallest = events;
            }
        }

        // Check the smallest candidate set against each term. Keep the phrase's term order for matching.
        eventIds = new HashSet<>(smallest);
        for (Set<String> events : eventsByTerm) {
            if (events != smallest) {
                eventIds.retainAll(events);
                if (eventIds.isEmpty()) {
                    break;
                }
            }
        }

        /*
         * TODO: consider adding an optimization here to determine if the query is satisfiable based on an analysis of the the fields in the function vs the
         * terms present in the termOffsetMap
         */

        if (eventIds.isEmpty()) {
            if (log.isTraceEnabled()) {
                log.trace("Failing process() because of an empty event id intersection across the terms");
            }
            return false;
        }

        return true;
    }

    /**
     * Evaluate whether there is an unordered set of terms that are within the defined distance.
     *
     * @return a collection of fields that satisfied the function, or en empty collection if no field hit
     */
    public Collection<String> evaluate() {
        if (computable()) {

            Set<String> hitFields = new HashSet<>();
            Map<String,ListMultimap<String,Collection<TermWeightPosition>>> offsetsByEvent = groupOffsetsByEvent();

            for (String eventId : eventIds) {
                ListMultimap<String,Collection<TermWeightPosition>> offsetsByField = offsetsByEvent.remove(eventId);
                if (offsetsByField == null) {
                    continue;
                }

                for (String field : offsetsByField.keySet()) {
                    List<Collection<TermWeightPosition>> positions = offsetsByField.get(field);
                    if (positions.size() < terms.length) {
                        continue;
                    }

                    // Evaluators may modify their input lists.
                    List<List<TermWeightPosition>> offsets = Lists.newArrayListWithCapacity(terms.length);
                    for (Collection<TermWeightPosition> termPositions : positions) {
                        offsets.add(Lists.newArrayList(termPositions));
                    }

                    String logPrefix = "";
                    if (log.isTraceEnabled()) {
                        StringBuilder sb = new StringBuilder();
                        sb.append("Testing content evaluation in ").append(field).append('(').append(eventId).append(") over terms: [");
                        int length = terms.length;
                        for (int i = 0; i < length; i++) {
                            String term = terms[i];
                            String offset = i < offsets.size() ? offsets.get(i).toString() : "[]";

                            sb.append(term).append(":").append(offset);
                            if (i < length - 1) {
                                sb.append(", ");
                            }
                        }
                        sb.append("]");

                        logPrefix = sb.toString();
                    }

                    // evaluate the offsets
                    if (evaluate(field, eventId, offsets)) {
                        if (log.isTraceEnabled()) {
                            log.trace(logPrefix + " satisfied the content function");
                        }
                        hitFields.add(field);
                    } else if (log.isTraceEnabled()) {
                        log.trace(logPrefix + " did not satisfy the content function");
                    }
                }
                // returning on the first event that satisfies the function will potentially miss
                // other valid hit fields
            }

            if (!hitFields.isEmpty()) {
                return hitFields;
            }
        }

        return Collections.emptySet();
    }

    private Map<String,ListMultimap<String,Collection<TermWeightPosition>>> groupOffsetsByEvent() {
        Map<String,ListMultimap<String,Collection<TermWeightPosition>>> offsetsByEvent = new HashMap<>();
        // Group in phrase order, including repeated terms.
        for (String term : terms) {
            Map<Zone,Collection<TermWeightPosition>> termOffsets = termOffsetMap.getTermFrequencyList(term).fetchOffsets().asMap();
            for (Map.Entry<Zone,Collection<TermWeightPosition>> entry : termOffsets.entrySet()) {
                Zone zone = entry.getKey();
                String eventId = zone.getEventId();
                String field = zone.getZone();
                if (!eventIds.contains(eventId) || (!fields.isEmpty() && !isRelevantField(field))) {
                    continue;
                }

                // Prefer expansion offsets. Explicit fields can use non-expansion offsets as a fallback.
                if (!zone.isContentExpansionField() && (fields.isEmpty() || termOffsets.containsKey(new Zone(field, true, eventId)))) {
                    continue;
                }

                offsetsByEvent.computeIfAbsent(eventId, ignored -> ArrayListMultimap.create(1, terms.length)).put(field, entry.getValue());
            }
        }
        return offsetsByEvent;
    }

    /**
     * Return whether the candidate field should be considered during content-function evaluation. This accepts exact field matches and grouped variants of a
     * queried base field, e.g. {@code CONTENT} matching {@code CONTENT.1}.
     *
     * @param candidateField
     *            the field found in the term-frequency data
     * @return true if the field is relevant for evaluation
     */
    protected boolean isRelevantField(String candidateField) {
        for (String field : fields) {
            if (field.equals(candidateField) || JexlASTHelper.isGroupedFieldMatch(field, candidateField)) {
                return true;
            }
        }
        return false;
    }

    @Override
    public String toString() {
        return "ContentFunctionEvaluator{fields=" + fields + ", distance=" + distance + ", terms=" + Arrays.toString(terms) + ", termOffsetMap=" + termOffsetMap
                        + ", canProcess=" + canProcess + ", eventIds=" + eventIds + '}';
    }

}
