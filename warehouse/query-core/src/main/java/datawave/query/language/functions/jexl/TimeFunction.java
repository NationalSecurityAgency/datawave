package datawave.query.language.functions.jexl;

import java.text.MessageFormat;
import java.util.ArrayList;
import java.util.List;

import datawave.query.jexl.functions.ArgumentFunctions;
import datawave.query.language.functions.QueryFunction;
import datawave.webservice.query.exception.BadRequestQueryException;
import datawave.webservice.query.exception.DatawaveErrorCode;

/**
 * function to test whether two key/value pairs match within datafields of the same (grouping context) group For example FROM_ADDRESS.1 == 1.2.3.4 and
 * DIRECTION.1 == 1
 *
 * {@code Collection<?> timeFunction(Object time1, Object time2, String operatorString, String equalityString, long goal)}
 */
public class TimeFunction extends JexlQueryFunction {

    private static final String TODAY = "TODAY()";
    private static final String NOW = "NOW()";

    public TimeFunction() {
        super("time_function", new ArrayList<>());
    }

    @Override
    public void validate() throws IllegalArgumentException {
        if (this.parameterList.size() != 5) {
            BadRequestQueryException qe = new BadRequestQueryException(DatawaveErrorCode.INVALID_FUNCTION_ARGUMENTS, MessageFormat.format("{0}", this.name));
            throw new IllegalArgumentException(qe);
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        List<String> params = getParameterList();
        sb.append(toTimeArgument(params.get(0)));
        sb.append(", ");
        sb.append(toTimeArgument(params.get(1)));
        sb.append(", ");
        sb.append(this.escapeString(params.get(2)));
        sb.append(", ");
        sb.append(this.escapeString(params.get(3)));
        sb.append(", ");
        sb.append(params.get(4));
        sb.insert(0, "filter:timeFunction(");
        sb.append(")");
        return sb.toString();
    }

    /**
     * Translate an inline time function argument, e.g. {@code TODAY()}, to its JEXL equivalent, e.g. {@code arg:today()}. Any other argument is returned as is.
     *
     * @param param
     *            the time argument
     * @return the JEXL time argument
     */
    private String toTimeArgument(String param) {
        String normalized = param.replaceAll("\\s", "").toUpperCase();
        if (normalized.equals(TODAY)) {
            return ArgumentFunctions.ARG_FUNCTION_NAMESPACE + ":" + ArgumentFunctions.TODAY + "()";
        } else if (normalized.equals(NOW)) {
            return ArgumentFunctions.ARG_FUNCTION_NAMESPACE + ":" + ArgumentFunctions.NOW + "()";
        }
        return param;
    }

    @Override
    public QueryFunction duplicate() {
        return new TimeFunction();
    }

}
