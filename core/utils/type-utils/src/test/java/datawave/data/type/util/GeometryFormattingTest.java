package datawave.data.type.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.ObjectStreamClass;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.jupiter.api.Test;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.PrecisionModel;
import org.locationtech.jts.geom.impl.PackedCoordinateSequenceFactory;
import org.locationtech.jts.io.WKTReader;

class GeometryFormattingTest {
    private static final String[] SHAPES = {"POINT EMPTY", "POINT (-0.0 1.2345678901234567)", "POINT Z (1.23456789 -2.3456789 3)", "POINT M (1 2 3)",
            "POINT ZM (1 2 3 4)", "POINT (NaN Infinity)", "LINESTRING EMPTY", "LINESTRING (0 0, 0.000000001 0.000000002, 180 90)",
            "POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0), (1 1, 1 2, 2 2, 2 1, 1 1))", "MULTIPOINT ((1 2), (3 4))", "MULTILINESTRING ((0 0, 1 1), (2 2, 3 3))",
            "MULTIPOLYGON (((0 0, 1 0, 0 1, 0 0)))", "GEOMETRYCOLLECTION (POINT EMPTY, GEOMETRYCOLLECTION (POINT (1 2)), LINESTRING (0 0, 1 1))"};

    @Test
    void preservesJavaSerializationId() {
        assertEquals(-7203805978073293057L, ObjectStreamClass.lookup(AbstractGeometry.class).getSerialVersionUID());
    }

    @Test
    void matchesJtsAcrossShapesPrecisionsAndCoordinateStorage() throws Exception {
        for (PrecisionModel precision : precisions()) {
            for (int storage : new int[] {PackedCoordinateSequenceFactory.DOUBLE, PackedCoordinateSequenceFactory.FLOAT}) {
                WKTReader reader = new WKTReader(new GeometryFactory(precision, 4326, new PackedCoordinateSequenceFactory(storage)));
                for (String shape : SHAPES) {
                    org.locationtech.jts.geom.Geometry geometry = reader.read(shape);
                    assertEquals(geometry.toText(), new Geometry(geometry).toString(), shape);
                }
            }
        }
    }

    @Test
    void switchesPrecisionAndKeepsThreadsIndependent() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Void>> tasks = new ArrayList<>();
            for (int thread = 0; thread < 16; thread++) {
                final int seed = thread;
                tasks.add(() -> {
                    Random random = new Random(seed);
                    PrecisionModel[] precisions = precisions();
                    for (int i = 0; i < 300; i++) {
                        GeometryFactory factory = new GeometryFactory(precisions[(i + seed) % precisions.length]);
                        org.locationtech.jts.geom.Point point = factory
                                        .createPoint(new Coordinate(random.nextDouble() * 360 - 180, random.nextDouble() * 180 - 90));
                        assertEquals(point.toText(), new Point(point).toString());
                    }
                    return null;
                });
            }
            for (Future<Void> result : executor.invokeAll(tasks)) {
                result.get();
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void formatsTheCurrentGeometryAfterCoordinateChanges() {
        org.locationtech.jts.geom.Point point = new GeometryFactory().createPoint(new Coordinate(1, 2));
        Point delegate = new Point(point);
        assertEquals(point.toText(), delegate.toString());
        point.getCoordinateSequence().setOrdinate(0, 0, 3);
        point.geometryChanged();
        assertEquals("POINT (3 2)", delegate.toString());
    }

    private static PrecisionModel[] precisions() {
        return new PrecisionModel[] {new PrecisionModel(), new PrecisionModel(PrecisionModel.FLOATING_SINGLE), new PrecisionModel(1), new PrecisionModel(1000),
                new PrecisionModel(1e12), new PrecisionModel(0.001), new PrecisionModel(1e30)};
    }
}
