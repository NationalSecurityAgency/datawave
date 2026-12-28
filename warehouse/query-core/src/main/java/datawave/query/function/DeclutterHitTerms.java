package datawave.query.function;

import static datawave.query.function.JexlEvaluation.HIT_TERM_FIELD;

import java.util.Map.Entry;

import org.apache.accumulo.core.data.Key;

import com.google.common.base.Function;
import com.google.common.collect.HashMultimap;
import com.google.common.collect.SetMultimap;

import datawave.query.attributes.Attribute;
import datawave.query.attributes.Attributes;
import datawave.query.attributes.Content;
import datawave.query.attributes.Document;
import datawave.query.jexl.JexlASTHelper;

/**
 * Removes the individual words of a phrase from the {@code HIT_TERM} field when the phrase itself is a hit term.
 * <p>
 * A phrase {@code FIELD:"a b"} is planned as {@code content:phrase(FIELD, termOffsetMap, 'a', 'b') && FIELD == 'a' && FIELD == 'b'}, which generates the hit
 * terms {@code FIELD:a b}, {@code FIELD:a} and {@code FIELD:b}. Only {@code FIELD:a b} is retained by this function.
 * <p>
 * A word that is also searched for explicitly, e.g. {@code FIELD:"a b" AND FIELD:b} cannot be told apart from an expanded one, and will be removed as well.
 * <p>
 * This must run after excerpts are generated and fields are limited because both need the individual words.
 */
public class DeclutterHitTerms implements Function<Entry<Key,Document>,Entry<Key,Document>> {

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
            if (!isPhraseWord(hitTerm, phraseWords)) {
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
