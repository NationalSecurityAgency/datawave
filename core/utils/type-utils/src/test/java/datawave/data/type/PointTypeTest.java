package datawave.data.type;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import java.io.ObjectStreamClass;

import org.junit.jupiter.api.Test;

import com.esotericsoftware.kryo.io.Input;
import com.esotericsoftware.kryo.io.Output;

class PointTypeTest {
    @Test
    void preservesJavaSerializationId() {
        assertEquals(-7910507657952333686L, ObjectStreamClass.lookup(PointType.class).getSerialVersionUID());
    }

    @Test
    void replacesCachedTextWhenDelegateChanges() {
        PointType point = point("POINT (1 2)");
        point.sizeInBytes();
        String oldIndex = point.getNormalizedValue();
        point.setDelegateFromString("POINT (3 4)");
        assertEquals("POINT (3 4)", point.toString());
        assertEquals("POINT (3 4)", point.getDelegateAsString());
        assertNotEquals(oldIndex, point.getNormalizedValue());
    }

    @Test
    void replacesCachedTextWhenAnInstanceIsReadAgain() {
        PointType target = point("POINT (1 2)");
        target.sizeInBytes();
        PointType source = point("POINT (3.123456789012345 4.123456789012345)");
        try (Output output = new Output(256)) {
            source.write(null, output);
            try (Input input = new Input(output.toBytes())) {
                target.read(null, input);
            }
        }
        assertEquals(source.toString(), target.toString());
        assertEquals(source.getDelegateAsString(), target.getDelegateAsString());
        assertEquals(source.getNormalizedValue(), target.getNormalizedValue());
    }

    private static PointType point(String text) {
        PointType point = new PointType();
        point.setDelegateFromString(text);
        return point;
    }
}
