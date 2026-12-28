package datawave.data.normalizer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.jupiter.api.Test;
import org.locationtech.geowave.core.geotime.util.GeometryUtils;
import org.locationtech.geowave.core.index.sfc.data.MultiDimensionalNumericData;
import org.locationtech.geowave.core.store.api.Index;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.io.WKTReader;

import datawave.data.type.util.Point;

class PointIndexCompatibilityTest {
    private final PointNormalizer normalizer = new PointNormalizer();

    @Test
    void matchesGeneralConstraintsAcrossResolutionsAndHilbertCellBoundaries() {
        Random random = new Random(20261207);
        for (double scale : new double[] {1, 1e3, 1e7, 1e12, 1e16}) {
            GeometryFactory factory = new GeometryFactory(new PrecisionModel(scale));
            for (int i = 0; i < 400; i++) {
                Coordinate coordinate = new Coordinate(random.nextDouble() * 360 - 180, random.nextDouble() * 180 - 90);
                factory.getPrecisionModel().makePrecise(coordinate);
                assertCompatible(new Point(factory.createPoint(coordinate)));
            }
        }
        GeometryFactory factory = new GeometryFactory();
        for (int bit : new int[] {0, 1, 15, 30, 31}) {
            double x = -180 + Math.scalb(360.0, -bit);
            double y = -180 + Math.scalb(360.0, -bit);
            for (double lon : new double[] {Math.nextDown(x), x, Math.nextUp(x)}) {
                for (double lat : new double[] {Math.nextDown(y), y, Math.nextUp(y)}) {
                    assertCompatible(new Point(factory.createPoint(new Coordinate(lon, lat))));
                }
            }
        }
    }

    @Test
    void preservesEmptyOutOfRangeAndNonFiniteBehavior() throws Exception {
        for (String wkt : new String[] {"POINT EMPTY", "POINT (-180 -90)", "POINT (180 90)", "POINT (-0.0 0.0)", "POINT (181 91)", "POINT (-181 -91)",
                "POINT (NaN NaN)", "POINT (Infinity 0)", "POINT (0 -Infinity)", "POINT Z (1 2 3)"}) {
            assertCompatible(new Point((org.locationtech.jts.geom.Point) new WKTReader().read(wkt)));
        }
    }

    @Test
    void retainsGeneralConstraintHandlingForAnAlternateIndex() {
        PointNormalizer alternateIndex = new PointNormalizer() {
            @Override
            public Index getIndex() {
                return GeometryNormalizer.getGeometryIndex();
            }
        };
        Point point = new Point(new GeometryFactory().createPoint(new Coordinate(-77.0365, 38.8977)));
        assertEquals(normalizer.normalizeDelegateType(point), alternateIndex.normalizeDelegateType(point));
    }

    private void assertCompatible(Point point) {
        String expected;
        try {
            List<byte[]> indices = new ArrayList<>();
            for (MultiDimensionalNumericData range : GeometryUtils.basicConstraintsFromGeometry(point.getJTSGeometry())
                            .getIndexConstraints(normalizer.getIndex())) {
                indices.addAll(normalizer.getIndexStrategy().getInsertionIds(range, 1).getCompositeInsertionIds());
            }
            if (indices.size() != 1) {
                throw new IllegalArgumentException("Cannot normalize input geometry, no resulting indices");
            }
            expected = AbstractGeometryNormalizer.getEncodedStringFromIndexBytes(indices.get(0));
        } catch (RuntimeException error) {
            RuntimeException actual = assertThrows(error.getClass(), () -> normalizer.normalizeDelegateType(point));
            assertEquals(error.getMessage(), actual.getMessage());
            return;
        }
        assertEquals(expected, normalizer.normalizeDelegateType(point), point.toString());
    }
}
