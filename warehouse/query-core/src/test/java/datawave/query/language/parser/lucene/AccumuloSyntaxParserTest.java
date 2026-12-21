package datawave.query.language.parser.lucene;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;

import org.apache.lucene.queryparser.flexible.core.QueryNodeParseException;
import org.apache.lucene.queryparser.flexible.core.nodes.AndQueryNode;
import org.apache.lucene.queryparser.flexible.core.nodes.FunctionQueryNode;
import org.apache.lucene.queryparser.flexible.core.nodes.GroupQueryNode;
import org.apache.lucene.queryparser.flexible.core.nodes.QueryNode;
import org.junit.jupiter.api.Test;

/**
 * Tests for the function argument handling in the grammar of {@link AccumuloSyntaxParser}.
 */
class AccumuloSyntaxParserTest {

    @Test
    void testInlineFunctionArgumentInSecondPosition() throws QueryNodeParseException {
        FunctionQueryNode node = parseFunction("#TIME_FUNCTION(EVENT_DATE, TODAY(), '-', '>', 1)");
        assertEquals("TIME_FUNCTION", node.getFunction());
        assertEquals(List.of("EVENT_DATE", "TODAY()", "-", ">", "1"), node.getParameterList());
    }

    @Test
    void testInlineFunctionArgumentInFirstPosition() throws QueryNodeParseException {
        FunctionQueryNode node = parseFunction("#TIME_FUNCTION(NOW(), EVENT_DATE, '-', '>', 1)");
        assertEquals(List.of("NOW()", "EVENT_DATE", "-", ">", "1"), node.getParameterList());
    }

    @Test
    void testInlineFunctionArgumentsInBothPositions() throws QueryNodeParseException {
        FunctionQueryNode node = parseFunction("#TIME_FUNCTION(NOW(),TODAY(),'-','<',1)");
        assertEquals(List.of("NOW()", "TODAY()", "-", "<", "1"), node.getParameterList());
    }

    @Test
    void testInlineFunctionArgumentWithInnerWhitespace() throws QueryNodeParseException {
        FunctionQueryNode node = parseFunction("#TIME_FUNCTION(EVENT_DATE, TODAY( ), '-', '>', 1)");
        assertEquals(List.of("EVENT_DATE", "TODAY( )", "-", ">", "1"), node.getParameterList());
    }

    @Test
    void testInlineFunctionArgumentAsLastArgument() throws QueryNodeParseException {
        FunctionQueryNode node = parseFunction("#FUNC(FIELD, TODAY() )");
        assertEquals(List.of("FIELD", "TODAY()"), node.getParameterList());
    }

    @Test
    void testQuotedArgumentsWithParensAreUnchanged() throws QueryNodeParseException {
        FunctionQueryNode node = parseFunction("#INCLUDE(FIELD, 'rege(x)')");
        assertEquals(List.of("FIELD", "rege(x)"), node.getParameterList());
    }

    @Test
    void testFunctionFollowedByGroupIsNotConsumedByFunction() throws QueryNodeParseException {
        QueryNode node = parse("#INCLUDE(FIELD, regex) AND (F:S)");
        assertInstanceOf(AndQueryNode.class, node);
        assertInstanceOf(FunctionQueryNode.class, node.getChildren().get(0));
        assertEquals(List.of("FIELD", "regex"), ((FunctionQueryNode) node.getChildren().get(0)).getParameterList());
        assertInstanceOf(GroupQueryNode.class, node.getChildren().get(1));
    }

    @Test
    void testInlineFunctionArgumentWithArgumentsIsRejected() {
        assertThrows(QueryNodeParseException.class, () -> parse("#TIME_FUNCTION(EVENT_DATE, TODAY(1), '-', '>', 1)"));
    }

    @Test
    void testUnbalancedInlineFunctionArgumentIsRejected() {
        assertThrows(QueryNodeParseException.class, () -> parse("#TIME_FUNCTION(EVENT_DATE, TODAY(, '-', '>', 1)"));
    }

    @Test
    void testWhitespaceBeforeInlineFunctionParenIsRejected() {
        assertThrows(QueryNodeParseException.class, () -> parse("#TIME_FUNCTION(EVENT_DATE, TODAY (), '-', '>', 1)"));
    }

    private QueryNode parse(String query) throws QueryNodeParseException {
        return new AccumuloSyntaxParser().parse(query, "");
    }

    private FunctionQueryNode parseFunction(String query) throws QueryNodeParseException {
        QueryNode node = parse(query);
        assertInstanceOf(FunctionQueryNode.class, node);
        return (FunctionQueryNode) node;
    }
}
