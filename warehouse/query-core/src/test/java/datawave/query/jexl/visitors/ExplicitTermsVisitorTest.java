package datawave.query.jexl.visitors;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.util.Set;

import org.apache.commons.jexl3.parser.ParseException;
import org.junit.jupiter.api.Test;

import datawave.query.jexl.JexlASTHelper;

public class ExplicitTermsVisitorTest {

    @Test
    public void testTerms() throws ParseException {
        assertTerms("FOO == 'bar'", "FOO:bar");
        assertTerms("FOO == 'bar' && (FOO == 'baz' || _ANYFIELD_ == 'a:b')", "FOO:bar", "FOO:baz", "_ANYFIELD_:a:b");
    }

    @Test
    public void testPhraseWordsAreNotTerms() throws ParseException {
        assertTerms("content:phrase(FOO, termOffsetMap, 'bar', 'baz')");
        assertTerms("content:phrase(FOO, termOffsetMap, 'bar', 'baz') && FOO == 'bar'", "FOO:bar");
    }

    @Test
    public void testNegatedTermsIgnored() throws ParseException {
        assertTerms("FOO == 'bar' && !(FOO == 'baz' || FOO == 'boo')", "FOO:bar");
    }

    @Test
    public void testOtherOperatorsIgnored() throws ParseException {
        assertTerms("FOO =~ 'ba.*' && FOO == null && filter:includeRegex(FOO, 'bar')");
    }

    private void assertTerms(String query, String... expected) throws ParseException {
        assertEquals(Set.of(expected), ExplicitTermsVisitor.getTerms(JexlASTHelper.parseJexlQuery(query)));
    }
}
