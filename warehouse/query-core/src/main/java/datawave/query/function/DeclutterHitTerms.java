package datawave.query.function;

import static datawave.query.function.JexlEvaluation.HIT_TERM_FIELD;

import java.util.Collections;
import java.util.Map.Entry;
import java.util.Set;

import org.apache.accumulo.core.data.Key;

import com.google.common.base.Function;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.SetMultimap;

import datawave.query.Constants;
import datawave.query.attributes.Attribute;
import datawave.query.attributes.Attributes;
import datawave.query.attributes.Content;
import datawave.query.attributes.Document;
import datawave.query.attributes.ValueTuple;
import datawave.query.jexl.JexlASTHelper;

/**
 * Removes the individual words of a phrase from the {@code HIT_TERM} field when the phrase itself is a hit term.
 * <p>
 * A phrase {@code FIELD:"a b"} is planned as {@code content:phrase(FIELD, termOffsetMap, 'a', 'b') && FIELD == 'a' && FIELD == 'b'}, which generates the hit
 * terms {@code FIELD:a b}, {@code FIELD:a} and {@code FIELD:b}. Only {@code FIELD:a b} is retained by this function.
 * <p>
 * A word that is also searched for explicitly, e.g. {@code FIELD:"a b" AND FIELD:b}, is retained. It cannot be told apart from an expanded one in the planned
 * query, so the explicit terms must be provided by the planner.
 * <p>
 * This must run after excerpts are generated and fields are limited because both need the individual words.
 */
public class DeclutterHitTerms implements Function<Entry<Key,Document>,Entry<Key,Document>> {

    private final Set<String> explicitTerms;

    /**
     * @param explicitTerms
     *            the terms the user searched for explicitly, in the form {@code FIELD:normalizedValue}
     */
    public DeclutterHitTerms(Set<String> explicitTerms) {
        this.explicitTerms = explicitTerms;
    }

    @Override
    public Entry<Key,Document> apply(Entry<Key,Document> entry) {
        if (entry == null || entry.getValue() == null) {
            return entry;
        }

        Document document = entry.getValue();
        Attribute<?> attribute = document.get(HIT_TERM_FIELD);
        if (!(attribute instanceof Attributes)) {
            return entry;
        }

        Attributes hitTerms = (Attributes) attribute;
        SetMultimap<String,Attribute<?>> phraseWords = getPhraseWords(hitTerms);
        if (phraseWords.isEmpty()) {
            return entry;
        }

        Attributes retained = new Attributes(hitTerms.isToKeep());
        for (Attribute<? extends Comparable<?>> hitTerm : hitTerms.getAttributes()) {
            if (!isPhraseWord(hitTerm, phraseWords) || isExplicitTerm(hitTerm)) {
                retained.add(hitTerm);
            }
        }

        document.remove(HIT_TERM_FIELD);
        document.put(HIT_TERM_FIELD, retained);
        return entry;
    }

    /**
     * Get the attributes that make up each phrase, by field. A phrase is the only hit term that is backed by multiple attributes.
     */
    private SetMultimap<String,Attribute<?>> getPhraseWords(Attributes hitTerms) {
        SetMultimap<String,Attribute<?>> phraseWords = HashMultimap.create();
        for (Attribute<?> hitTerm : hitTerms.getAttributes()) {
            Attribute<?> source = getSource(hitTerm);
            if (source instanceof Attributes) {
                phraseWords.putAll(getField(hitTerm), ((Attributes) source).getAttributes());
            }
        }
        return phraseWords;
    }

    private boolean isPhraseWord(Attribute<?> hitTerm, SetMultimap<String,Attribute<?>> phraseWords) {
        Attribute<?> source = getSource(hitTerm);
        return source != null && phraseWords.containsEntry(getField(hitTerm), source);
    }

    /**
     * Determine if the user searched for this term, either in this field or unfielded. The hit term may contain the original value, so compare the normalized
     * values of its source.
     */
    private boolean isExplicitTerm(Attribute<?> hitTerm) {
        if (explicitTerms.isEmpty()) {
            return false;
        }
        String field = getField(hitTerm);
        for (ValueTuple tuple : getSource(hitTerm).visit(Collections.singleton(field), null)) {
            String value = ValueTuple.getNormalizedStringValue(tuple);
            if (explicitTerms.contains(field + ':' + value) || explicitTerms.contains(Constants.ANY_FIELD + ':' + value)) {
                return true;
            }
        }
        return false;
    }

    private Attribute<?> getSource(Attribute<?> hitTerm) {
        return hitTerm instanceof Content ? ((Content) hitTerm).getSource() : null;
    }

    /**
     * Get the field of a hit term without its context, a phrase may have hit on {@code FIELD.123} while its words hit on {@code FIELD}
     */
    private String getField(Attribute<?> hitTerm) {
        String term = ((Content) hitTerm).getContent();
        return JexlASTHelper.removeGroupingContext(term.substring(0, term.indexOf(':')));
    }
}
