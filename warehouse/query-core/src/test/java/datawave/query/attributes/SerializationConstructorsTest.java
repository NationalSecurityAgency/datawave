package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

import org.junit.jupiter.api.Test;

class SerializationConstructorsTest {
    @Test
    void reusesTheLookupAndCreatesIndependentValues() throws ReflectiveOperationException {
        Constructor<?> constructor = SerializationConstructors.constructor(Content.class);
        assertSame(constructor, SerializationConstructors.constructor(Content.class));
        assertNotSame(constructor.newInstance(), constructor.newInstance());
        assertEquals(Content.class, constructor.newInstance().getClass());
    }

    @Test
    void preservesCheckedLookupFailure() {
        assertThrows(NoSuchMethodException.class, () -> SerializationConstructors.constructor(DocumentConstructionTest.MissingDefaultType.class));
        assertThrows(NoSuchMethodException.class, () -> SerializationConstructors.constructor(DocumentConstructionTest.MissingDefaultType.class));
    }

    @Test
    void preservesConstructorAccessChecks() throws NoSuchMethodException {
        Constructor<?> constructor = SerializationConstructors.constructor(DocumentConstructionTest.PrivateDefaultType.class);
        assertThrows(IllegalAccessException.class, constructor::newInstance);
    }

    @Test
    void preservesInvocationFailure() throws NoSuchMethodException {
        Constructor<?> constructor = SerializationConstructors.constructor(DocumentConstructionTest.ThrowingDefaultType.class);
        InvocationTargetException failure = assertThrows(InvocationTargetException.class, constructor::newInstance);
        assertInstanceOf(IllegalStateException.class, failure.getCause());
    }
}
