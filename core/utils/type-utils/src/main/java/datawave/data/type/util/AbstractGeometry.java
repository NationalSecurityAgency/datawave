package datawave.data.type.util;

import java.io.Serializable;
import java.util.Objects;

import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.io.WKTWriter;

/**
 * The base GeoWave geometry delegate object, which wraps the underlying JTS geometry
 *
 * @param <T>
 *            The underlying JTS Geometry
 */
public abstract class AbstractGeometry<T extends org.locationtech.jts.geom.Geometry> implements Serializable {
    private static final long serialVersionUID = -7203805978073293057L;
    private static final ThreadLocal<GeometryWriter> writers = ThreadLocal.withInitial(GeometryWriter::new);

    protected final T jtsGeom;

    public AbstractGeometry(T jtsGeom) {
        this.jtsGeom = jtsGeom;
    }

    public T getJTSGeometry() {
        return jtsGeom;
    }

    @Override
    public String toString() {
        return writers.get().write(jtsGeom);
    }

    /**
     * JTS otherwise creates both a writer and a decimal formatter for every toText() call. Writers are confined to a thread and retain no geometry. Only the
     * precision's significant digit count affects WKT formatting. Keep a bounded set of common precisions so alternating models also reuse their formatters.
     */
    private static class GeometryWriter {
        // Floating models use 6 or 16 digits; fixed scales through 1e16 use at most 17.
        private final WKTWriter[] precisionWriters = new WKTWriter[18];
        private WKTWriter writer;
        private int significantDigits = Integer.MIN_VALUE;

        private String write(org.locationtech.jts.geom.Geometry geometry) {
            PrecisionModel precision = geometry.getPrecisionModel();
            int digits = precision.getMaximumSignificantDigits();
            if (digits != significantDigits) {
                writer = getWriter(precision, digits);
                significantDigits = digits;
            }
            return writer.write(geometry);
        }

        private WKTWriter getWriter(PrecisionModel precision, int digits) {
            if (digits >= 0 && digits < precisionWriters.length) {
                WKTWriter cached = precisionWriters[digits];
                if (cached == null) {
                    cached = createWriter(precision);
                    precisionWriters[digits] = cached;
                }
                return cached;
            }
            // Uncommon precisions reuse the last writer without growing the per-thread cache.
            return createWriter(precision);
        }

        private WKTWriter createWriter(PrecisionModel precision) {
            WKTWriter result = new WKTWriter();
            result.setPrecisionModel(precision);
            return result;
        }
    }

    @Override
    public int hashCode() {
        return Objects.hashCode(jtsGeom);
    }

    @Override
    public boolean equals(Object o) {
        if (o instanceof Geometry) {
            Geometry other = (Geometry) o;
            return Objects.equals(jtsGeom, other.jtsGeom);
        }
        return false;
    }
}
