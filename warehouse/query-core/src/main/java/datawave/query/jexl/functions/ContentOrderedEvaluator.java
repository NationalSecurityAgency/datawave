package datawave.query.jexl.functions;

import java.util.ArrayList;
import java.util.List;
import java.util.RandomAccess;
import java.util.Set;
import java.util.TreeSet;

import org.apache.log4j.Logger;

import datawave.ingest.protobuf.TermWeightPosition;
import datawave.query.postprocessing.tf.TermOffsetMap;

/**
 * <p>
 * To support phrase() queries on all unicode terms, the terms are presented as an array of Strings and the TermWeightPosition offset lists are stored in the
 * <code>Map&lt;String, List&lt;TermFrequencyList&gt;&gt;</code>. There should be an entry in the map for each term provided in the function call
 * </p>
 *
 * <b>Functions</b>
 * <ul>
 * <li>content:phrase(map, term1, term2, ...)
 * <ul>
 * <li>Only matches true, a list of positions &gt; 0, on documents that contain the terms adjacent to each other in the order provided. Synonyms at the same
 * position are considered adjacent.</li>
 * </ul>
 * </li>
 * <li>content:phrase(zone, map, term1, term2, ...)
 * <ul>
 * <li>Same as content:phrase() but with a zone specified</li>
 * </ul>
 * </li>
 * <li>content:phrase(zone, score, map, term1, term2, ...)
 * <ul>
 * <li>Same as content:phrase() but with a zone and max score filter specified</li>
 * </ul>
 * </li>
 * </ul>
 */
public class ContentOrderedEvaluator extends ContentFunctionEvaluator {

    private static final Logger log = Logger.getLogger(ContentOrderedEvaluator.class);

    public ContentOrderedEvaluator(Set<String> fields, int distance, float maxScore, TermOffsetMap termOffsetMap, String... terms) {
        super(fields, distance, maxScore, termOffsetMap, terms);
    }

    @Override
    protected boolean evaluate(String field, String eventId, List<List<TermWeightPosition>> offsets) {
        if (offsets.isEmpty() || offsets.size() < terms.length) {
            return false;
        }

        List<List<TermWeightPosition>> positions = preparePositions(offsets);
        if (positions == null) {
            return false;
        }

        int[] cursors = new int[positions.size()];
        int[] alternatives = new int[positions.size()];
        while (trim(positions, cursors)) {
            if (isConverged(field, eventId, positions, cursors)) {
                return true;
            }

            // Try the same alternatives as the main scan without advancing its cursors.
            if (advanceAlternative(positions, cursors, alternatives)) {
                do {
                    if (isConverged(field, eventId, positions, alternatives)) {
                        return true;
                    }
                } while (advanceAlternative(positions, alternatives, alternatives));
            }

            if (++cursors[0] == positions.get(0).size()) {
                return false;
            }
        }
        return false;
    }

    private List<List<TermWeightPosition>> preparePositions(List<List<TermWeightPosition>> offsets) {
        List<List<TermWeightPosition>> positions = offsets instanceof RandomAccess ? offsets : new ArrayList<>(offsets);
        for (int i = 0; i < positions.size(); i++) {
            List<TermWeightPosition> termOffsets = positions.get(i);
            if (termOffsets.isEmpty()) {
                return null;
            }
            // Term-frequency offsets normally arrive sorted by low offset, then by offset.
            if (isReadyForCursor(termOffsets)) {
                continue;
            }

            // Direct callers can supply unsorted or duplicate positions. Filter scores before deduplicating.
            Set<TermWeightPosition> sorted = new TreeSet<>();
            for (TermWeightPosition position : termOffsets) {
                if (position.getScore() <= maxScore) {
                    sorted.add(position);
                } else if (log.isTraceEnabled()) {
                    log.trace("[" + terms[i] + "] Skip score => " + position);
                }
            }
            if (sorted.isEmpty()) {
                return null;
            }
            if (positions == offsets) {
                positions = new ArrayList<>(offsets);
            }
            positions.set(i, new ArrayList<>(sorted));
        }
        return positions;
    }

    private boolean isReadyForCursor(List<TermWeightPosition> positions) {
        if (!(positions instanceof RandomAccess)) {
            return false;
        }
        TermWeightPosition previous = null;
        for (TermWeightPosition position : positions) {
            if (position.getScore() > maxScore || (previous != null && previous.compareTo(position) >= 0)) {
                return false;
            }
            previous = position;
        }
        return true;
    }

    private boolean trim(List<List<TermWeightPosition>> positions, int[] cursors) {
        for (int i = 1; i < cursors.length; i++) {
            TermWeightPosition first = positions.get(i - 1).get(cursors[i - 1]);
            List<TermWeightPosition> second = positions.get(i);
            boolean sameTerm = terms[i - 1].equals(terms[i]);
            int comparison = first.compareTo(second.get(cursors[i]));
            while (comparison > 0 || (comparison == 0 && sameTerm)) {
                if (++cursors[i] == second.size()) {
                    return false;
                }
                comparison = first.compareTo(second.get(cursors[i]));
            }
        }
        return true;
    }

    private boolean advanceAlternative(List<List<TermWeightPosition>> positions, int[] current, int[] alternatives) {
        for (int i = 1; i < current.length; i++) {
            List<TermWeightPosition> termOffsets = positions.get(i);
            int next = current[i] + 1;
            if (next < termOffsets.size() && !terms[i - 1].equals(terms[i]) && isWithin(positions.get(i - 1).get(current[i - 1]), termOffsets.get(next))) {
                if (alternatives != current) {
                    System.arraycopy(current, 0, alternatives, 0, current.length);
                }
                alternatives[i] = next;
                return true;
            }
        }
        return false;
    }

    private boolean isConverged(String field, String eventId, List<List<TermWeightPosition>> positions, int[] cursors) {
        if (positions.size() == 1) {
            return true;
        }
        TermWeightPosition previous = positions.get(0).get(cursors[0]);
        int startOffset = previous.getOffset();
        for (int i = 1; i < cursors.length; i++) {
            TermWeightPosition next = positions.get(i).get(cursors[i]);
            if (!isWithin(previous, next)) {
                return false;
            }
            previous = next;
        }

        if (termOffsetMap.shouldRecordPhraseIndex(field)) {
            int endOffset = previous.getOffset();
            termOffsetMap.addPhraseIndexTriplet(field, eventId, startOffset, endOffset);
            if (log.isTraceEnabled()) {
                log.trace("Adding phrase indexes [" + startOffset + "," + endOffset + "] for field " + field + " for event " + eventId + " to jexl context");
            }
        }
        return true;
    }

    private boolean isWithin(TermWeightPosition first, TermWeightPosition second) {
        if (first.getOffset() == second.getOffset() && (!first.getZeroOffsetMatch() || !second.getZeroOffsetMatch())) {
            return false;
        }
        return first.getLowOffset() <= second.getOffset() && second.getLowOffset() <= first.getOffset() + distance;
    }
}
