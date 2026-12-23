package datawave.query.jexl.visitors;

import java.text.MessageFormat;
import java.time.Clock;

import org.apache.commons.jexl3.parser.ASTFunctionNode;
import org.apache.commons.jexl3.parser.ASTStringLiteral;
import org.apache.commons.jexl3.parser.JexlNode;
import org.apache.commons.jexl3.parser.JexlNodes;

import datawave.query.exceptions.DatawaveFatalQueryException;
import datawave.query.jexl.functions.ArgumentFunctions;
import datawave.query.jexl.functions.EvaluationPhaseFilterFunctions;
import datawave.query.jexl.functions.EvaluationPhaseFilterFunctionsDescriptor;
import datawave.query.jexl.functions.FunctionJexlNodeVisitor;
import datawave.util.time.DateHelper;
import datawave.webservice.query.exception.BadRequestQueryException;
import datawave.webservice.query.exception.DatawaveErrorCode;
import datawave.webservice.query.exception.NotFoundQueryException;

/**
 * Replaces each inline time function in the {@value ArgumentFunctions#ARG_FUNCTION_NAMESPACE} namespace, e.g. {@code arg:today()} or {@code arg:now()}, with a
 * string literal holding its value as a GMT date, e.g. {@code '2026-12-21T23:59:59.999Z'}. A date string is used rather than the milliseconds since the epoch,
 * because {@code filter:timeFunction} parses its arguments using known date patterns, and so reads a number such as {@code 20211006} as a yyyyMMdd date. The
 * current time is read once per visit, so every inline time function in a query resolves against the same instant. A {@code filter:timeFunction} whose first
 * and second arguments are both inline time functions is rejected, since it references no field.
 */
public class InlineTimeFunctionVisitor extends RebuildingVisitor {

    /**
     * The end of the current day.
     */
    private final String today;

    /**
     * The current day and time.
     */
    private final String now;

    /**
     * Replace all inline time functions in the given tree with their values as of the current time.
     *
     * @param root
     *            the query tree
     * @param <T>
     *            the type of the root node
     * @return a copy of the tree with all inline time functions replaced
     */
    public static <T extends JexlNode> T replace(T root) {
        return replace(root, Clock.systemUTC());
    }

    /**
     * Replace all inline time functions in the given tree with their values as of the time given by the supplied clock.
     *
     * @param root
     *            the query tree
     * @param clock
     *            the clock supplying the current time
     * @param <T>
     *            the type of the root node
     * @return a copy of the tree with all inline time functions replaced
     */
    @SuppressWarnings("unchecked")
    public static <T extends JexlNode> T replace(T root, Clock clock) {
        if (root == null) {
            return null;
        }
        InlineTimeFunctionVisitor visitor = new InlineTimeFunctionVisitor(clock);
        return (T) root.jjtAccept(visitor, null);
    }

    /**
     * The clock to resolve today and now with.
     *
     * @param clock
     *            the clock
     */
    private InlineTimeFunctionVisitor(Clock clock) {
        // Read the time once so that today and now agree with each other.
        Clock fixed = Clock.fixed(clock.instant(), clock.getZone());
        // The values must be in a format known to EvaluationPhaseFilterFunctions.getTime(Object), and must retain milliseconds.
        this.today = DateHelper.format8601(ArgumentFunctions.today(fixed));
        this.now = DateHelper.format8601(ArgumentFunctions.now(fixed));
    }

    @Override
    public Object visit(ASTFunctionNode node, Object data) {
        FunctionJexlNodeVisitor function = FunctionJexlNodeVisitor.eval(node);

        // Comparing two inline time functions does not reference any field, so the result would be the same for every document.
        if (isTimeFunction(function) && function.args().size() >= 2 && isArgFunction(function.args().get(0)) && isArgFunction(function.args().get(1))) {
            BadRequestQueryException qe = new BadRequestQueryException(DatawaveErrorCode.INVALID_FUNCTION_ARGUMENTS,
                            MessageFormat.format("{0}:{1} requires at least one field as its first or second argument", function.namespace(), function.name()));
            throw new DatawaveFatalQueryException(qe);
        }

        // If we're not looking at an inline function, visit the children.
        if (!ArgumentFunctions.ARG_FUNCTION_NAMESPACE.equals(function.namespace())) {
            return super.visit(node, data);
        }

        // The inline functions today() or now() do not accept any arguments.
        if (!function.args().isEmpty()) {
            BadRequestQueryException qe = new BadRequestQueryException(DatawaveErrorCode.INVALID_FUNCTION_ARGUMENTS,
                            MessageFormat.format("{0}:{1} does not accept arguments", function.namespace(), function.name()));
            throw new DatawaveFatalQueryException(qe);
        }

        // Establish the value to substitute.
        String value;
        if (ArgumentFunctions.TODAY.equals(function.name())) {
            value = today;
        } else if (ArgumentFunctions.NOW.equals(function.name())) {
            value = now;
        } else {
            // We were given an unknown inline function.
            NotFoundQueryException qe = new NotFoundQueryException(DatawaveErrorCode.FUNCTION_NOT_FOUND,
                            MessageFormat.format("{0}:{1}", function.namespace(), function.name()));
            throw new DatawaveFatalQueryException(qe);
        }

        // Return a new string literal with the substituted value.
        ASTStringLiteral literal = JexlNodes.makeStringLiteral();
        JexlNodes.setLiteral(literal, value);
        literal.jjtSetParent(node.jjtGetParent());
        return literal;
    }

    /**
     * Return whether the given function visitor is looking at a time function.
     *
     * @param function
     *            the function
     * @return true if the visitor is looking at a time function, or false otherwise.
     */
    private static boolean isTimeFunction(FunctionJexlNodeVisitor function) {
        return EvaluationPhaseFilterFunctions.EVAL_PHASE_FUNCTION_NAMESPACE.equals(function.namespace())
                        && EvaluationPhaseFilterFunctionsDescriptor.TIME_FUNCTION.equals(function.name());
    }

    /**
     * Return whether the given node represents an inline argument function.
     *
     * @param node
     *            the node
     * @return true if the node is an inline argument function, or false otherwise
     */
    private static boolean isArgFunction(JexlNode node) {
        return node instanceof ASTFunctionNode && ArgumentFunctions.ARG_FUNCTION_NAMESPACE.equals(FunctionJexlNodeVisitor.eval(node).namespace());
    }
}
