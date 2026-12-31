package datawave.query.jexl.visitors;

import java.util.HashSet;
import java.util.Set;

import org.apache.commons.jexl3.parser.ASTEQNode;
import org.apache.commons.jexl3.parser.ASTNotNode;
import org.apache.commons.jexl3.parser.JexlNode;

import datawave.query.jexl.JexlASTHelper;

/**
 * Collects each equality term in a query in the form {@code FIELD:value}. Negated terms are ignored because they can never be a hit.
 * <p>
 * When run before functions are expanded into index queries, this returns the terms the user searched for, without the terms that come from expanding a phrase.
 */
public class ExplicitTermsVisitor extends BaseVisitor {

    private final Set<String> terms = new HashSet<>();

    private ExplicitTermsVisitor() {}

    /**
     * Get the equality terms in the query
     *
     * @param node
     *            the query
     * @return the terms in the form {@code FIELD:value}
     */
    public static Set<String> getTerms(JexlNode node) {
        ExplicitTermsVisitor visitor = new ExplicitTermsVisitor();
        node.jjtAccept(visitor, null);
        return visitor.terms;
    }

    @Override
    public Object visit(ASTEQNode node, Object data) {
        JexlASTHelper.IdentifierOpLiteral op = JexlASTHelper.getIdentifierOpLiteral(node);
        if (op != null && op.getLiteralValue() != null) {
            terms.add(op.deconstructIdentifier() + ':' + op.getLiteralValue());
        }
        return data;
    }

    @Override
    public Object visit(ASTNotNode node, Object data) {
        return data;
    }
}
