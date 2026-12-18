package datawave.data.type;

import org.apache.datasketches.common.SuppressFBWarnings;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;

import datawave.data.normalizer.Normalizer;

/**
 * Note: there were no significant optimizations found with overriding the Kryo {@link #read(Kryo, Input)} and {@link #write(Kryo, Output)} methods
 */
public class LcNoDiacriticsType extends BaseType<String> {

    private static final long serialVersionUID = -6219894926244790742L;
    private static final long STATIC_SIZE = PrecomputedSizes.STRING_STATIC_REF * 2 + Sizer.REFERENCE + 1;

    private transient boolean normalizedValueIsCurrent;

    public LcNoDiacriticsType() {
        super(Normalizer.LC_NO_DIACRITICS_NORMALIZER);
    }

    public LcNoDiacriticsType(String delegateString) {
        super(delegateString, Normalizer.LC_NO_DIACRITICS_NORMALIZER);
    }

    @Override
    public void setDelegate(String delegate) {
        // Reject incompatible raw Type arguments before BaseType stores them.
        super.setDelegate(delegate);
    }

    @Override
    public String normalize() {
        // Subclasses can have different normalization or mutation contracts.
        return normalizedValueIsCurrent && getClass() == LcNoDiacriticsType.class ? normalizedValue : super.normalize();
    }

    @Override
    public void setNormalizedValue(String normalizedValue) {
        normalizedValueIsCurrent = false;
        super.setNormalizedValue(normalizedValue);
    }

    @Override
    @SuppressFBWarnings(value = "ES_COMPARING_PARAMETER_STRING_WITH_EQ", justification = "Cache reuse requires the same String instance as the delegate")
    public void normalizeAndSetNormalizedValue(String valueToNormalize) {
        normalizedValueIsCurrent = false;
        super.normalizeAndSetNormalizedValue(valueToNormalize);
        normalizedValueIsCurrent = valueToNormalize == delegate;
    }

    /**
     * Two strings + normalizer reference
     *
     * @return the size in bytes
     */
    @Override
    public long sizeInBytes() {
        return STATIC_SIZE + (2L * normalizedValue.length()) + (2L * delegate.length());
    }
}
