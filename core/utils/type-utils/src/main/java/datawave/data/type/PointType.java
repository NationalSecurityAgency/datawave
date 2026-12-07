package datawave.data.type;

import com.esotericsoftware.kryo.Kryo;
import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;

import datawave.data.normalizer.Normalizer;
import datawave.data.type.util.Point;

/**
 * Provides support for point geometry types. Other geometry types are not compatible with this type.
 */
public class PointType extends AbstractGeometryType<Point> {
    // Preserve the historical Java serialization ID when adding cache invalidation methods.
    private static final long serialVersionUID = -7910507657952333686L;

    private String toString;
    private String delegateString;

    public PointType() {
        super(Normalizer.POINT_NORMALIZER);
    }

    @Override
    public void setDelegate(Point delegate) {
        toString = null;
        delegateString = null;
        super.setDelegate(delegate);
    }

    @Override
    public String getDelegateAsString() {
        if (delegateString == null) {
            // Share the canonical WKT cached by toString().
            delegateString = super.getDelegateAsString();
        }
        return delegateString;
    }

    @Override
    public String toString() {
        if (toString == null) {
            // Formatting WKT still allocates the output string even though AbstractGeometry reuses its writer.
            toString = super.toString();
        }
        return toString;
    }

    @Override
    public void write(Kryo kryo, Output output) {
        output.writeString(getDelegateAsString());
        output.writeString(getNormalizedValue());
    }

    @Override
    public void read(Kryo kryo, Input input) {
        String delegateString = input.readString();
        String normalizedValue = input.readString();

        this.toString = null;
        this.delegateString = null;
        this.delegate = normalizer.denormalize(delegateString);
        this.normalizedValue = normalizedValue;
    }

    @Override
    public long sizeInBytes() {
        return super.sizeInBytes() + toString().length() + getDelegateAsString().length();
    }
}
