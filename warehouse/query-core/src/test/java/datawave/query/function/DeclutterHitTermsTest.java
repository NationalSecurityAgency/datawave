package datawave.query.function;

import static datawave.query.function.JexlEvaluation.HIT_TERM_FIELD;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.security.ColumnVisibility;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import com.google.common.collect.Maps;

import datawave.query.attributes.Attribute;
import datawave.query.attributes.Attributes;
import datawave.query.attributes.Content;
import datawave.query.attributes.Document;

public class DeclutterHitTermsTest {

    private static final Key KEY = new Key("shard", "datatype\0uid", "", "A", 1L);

    private final Content big = new Content("big", KEY, true);
    private final Content red = new Content("red", KEY, true);
    private final Content dog = new Content("dog", KEY, true);

    private Attributes hitTerms;
    private Set<String> explicitTerms;

    @BeforeEach
    public void beforeEach() {
        hitTerms = new Attributes(true);
        explicitTerms = Set.of();
    }

    @Test
    public void testWordsRemovedWhenPhraseHit() {
        addWord("TOK", big);
        addWord("TOK", red);
        addWord("TOK", dog);
        addPhrase("TOK", "big red dog", big, red, dog);

        assertHitTerms("TOK:big red dog");
    }

    @Test
    public void testWordsRemovedWhenPhraseFieldHasContext() {
        addWord("TOK", big);
        addWord("TOK", red);
        addPhrase("TOK.123", "big red", big, red);

        assertHitTerms("TOK.123:big red");
    }

    @Test
    public void testOtherHitsKept() {
        addWord("TOK", big);
        addWord("TOK", red);
        addWord("TOK", dog);
        addWord("FOO", new Content("bar", KEY, true));
        addPhrase("TOK", "big red", big, red);

        assertHitTerms("TOK:big red", "TOK:dog", "FOO:bar");
    }

    @Test
    public void testSameWordInOtherFieldKept() {
        // attributes do not know their field, so the source of FOO:big is equal to the source of TOK:big
        addWord("TOK", big);
        addWord("TOK", red);
        addWord("FOO", new Content("big", KEY, true));
        addPhrase("TOK", "big red", big, red);

        assertHitTerms("TOK:big red", "FOO:big");
    }

    @Test
    public void testExplicitWordKept() {
        explicitTerms = Set.of("TOK:big");
        addWord("TOK", big);
        addWord("TOK", red);
        addPhrase("TOK.123", "big red", big, red);

        assertHitTerms("TOK.123:big red", "TOK:big");
    }

    @Test
    public void testExplicitUnfieldedWordKept() {
        explicitTerms = Set.of("_ANYFIELD_:big");
        addWord("TOK", big);
        addWord("TOK", red);
        addPhrase("TOK", "big red", big, red);

        assertHitTerms("TOK:big red", "TOK:big");
    }

    @Test
    public void testExplicitWordComparedByNormalizedValue() {
        Content original = new Content("BIG", KEY, true);
        explicitTerms = Set.of("TOK:big");
        addWord("TOK", original);
        addWord("TOK", red);
        addPhrase("TOK", "big red", original, red);

        assertHitTerms("TOK:big red", "TOK:BIG");
    }

    @Test
    public void testExplicitWordInOtherField() {
        explicitTerms = Set.of("FOO:big");
        addWord("TOK", big);
        addWord("TOK", red);
        addPhrase("TOK", "big red", big, red);

        assertHitTerms("TOK:big red");
    }

    @Test
    public void testMultiplePhrases() {
        addWord("TOK", big);
        addWord("TOK", red);
        addWord("TOK", dog);
        addPhrase("TOK", "big red", big, red);
        addPhrase("TOK", "red dog", red, dog);

        assertHitTerms("TOK:big red", "TOK:red dog");
    }

    @Test
    public void testNoPhrase() {
        addWord("TOK", big);
        addWord("TOK", red);

        assertHitTerms("TOK:big", "TOK:red");
    }

    @Test
    public void testHitWithoutSourceKept() {
        hitTerms.add(new Content("TOK:big", KEY, true));
        addPhrase("TOK", "red dog", red, dog);

        assertHitTerms("TOK:big", "TOK:red dog");
    }

    @Test
    public void testVisibilityPreserved() {
        ColumnVisibility visibility = new ColumnVisibility("A&B");
        addWord("TOK", big);
        addWord("TOK", red);
        addPhrase("TOK", "big red", big, red).setColumnVisibility(visibility);

        Attributes remaining = (Attributes) apply(hitTerms).get(HIT_TERM_FIELD);
        assertEquals(1, remaining.size());
        assertEquals(visibility, remaining.getAttributes().iterator().next().getColumnVisibility());
    }

    @Test
    public void testSingleHitTerm() {
        Content hitTerm = new Content("TOK:big", KEY, true, big);
        assertSame(hitTerm, apply(hitTerm).get(HIT_TERM_FIELD));
    }

    @Test
    public void testMissingHitTerm() {
        Document document = new Document();
        document.put("TOK", big);
        new DeclutterHitTerms(explicitTerms).apply(Maps.immutableEntry(KEY, document));
        assertFalse(document.containsKey(HIT_TERM_FIELD));
    }

    @Test
    public void testNullEntry() {
        assertNull(new DeclutterHitTerms(explicitTerms).apply(null));
    }

    private void addWord(String field, Content source) {
        hitTerms.add(new Content(field + ":" + source.getContent(), KEY, true, source));
    }

    private Content addPhrase(String field, String phrase, Content... words) {
        Attributes source = new Attributes(true);
        for (Content word : words) {
            source.add(word);
        }
        Content hitTerm = new Content(field + ":" + phrase, KEY, true, source);
        hitTerms.add(hitTerm);
        return hitTerm;
    }

    private Document apply(Attribute<?> hitTerm) {
        Document document = new Document();
        document.put(HIT_TERM_FIELD, hitTerm);
        Map.Entry<Key,Document> entry = Maps.immutableEntry(KEY, document);
        return new DeclutterHitTerms(explicitTerms).apply(entry).getValue();
    }

    private void assertHitTerms(String... expected) {
        Attributes remaining = (Attributes) apply(hitTerms).get(HIT_TERM_FIELD);
        Set<Object> actual = remaining.getAttributes().stream().map(Attribute::getData).collect(Collectors.toSet());
        assertEquals(Set.of(expected), actual);
    }
}
