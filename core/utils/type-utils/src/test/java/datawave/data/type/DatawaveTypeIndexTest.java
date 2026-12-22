package datawave.data.type;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

public class DatawaveTypeIndexTest {

    // Keep this compatibility list independent of the registry and append new wire IDs at the end.
    private static final Class<?>[] EXPECTED_TYPES = {DateType.class, GeoLatType.class, GeoLonType.class, GeometryType.class, GeoType.class,
            HexStringType.class, HitTermType.class, IpAddressType.class, IpV4AddressType.class, LcNoDiacriticsListType.class, LcNoDiacriticsType.class,
            LcType.class, MacAddressType.class, NoOpType.class, NumberListType.class, NumberType.class, PointType.class, RawDateType.class, StringType.class,
            TrimLeadingZerosType.class};

    @Test
    public void testGetIndexForTypeName() {
        assertEquals(EXPECTED_TYPES.length, DatawaveTypeIndex.size(), "Update the wire compatibility list when registering a type");
        for (int index = 1; index <= EXPECTED_TYPES.length; index++) {
            assertEquals(index, DatawaveTypeIndex.getIndexForTypeName(EXPECTED_TYPES[index - 1].getTypeName()));
        }
    }

    @Test
    public void testGetTypeNameForIndex() {
        for (int index = 1; index <= EXPECTED_TYPES.length; index++) {
            assertEquals(EXPECTED_TYPES[index - 1].getTypeName(), DatawaveTypeIndex.getTypeNameForIndex(index));
        }
    }

    @Test
    public void testGetIndexForTypeThatDoesNotExist() {
        assertEquals(0, DatawaveTypeIndex.getIndexForTypeName(BaseType.class.getTypeName()));
    }

    @Test
    public void testGetTypeNameForIndexThatDoesNotExist() {
        assertNull(DatawaveTypeIndex.getTypeNameForIndex(100));
        assertNull(DatawaveTypeIndex.getTypeNameForIndex(0));
        assertNull(DatawaveTypeIndex.getTypeNameForIndex(-3));
    }

    @Test
    public void testFactoriesMatchWireIdsAndCreateIndependentTypes() {
        for (int index = 1; index <= DatawaveTypeIndex.size(); index++) {
            Type<?> first = DatawaveTypeIndex.createType(index);
            Type<?> second = DatawaveTypeIndex.createType(index);
            assertEquals(DatawaveTypeIndex.getTypeNameForIndex(index), first.getClass().getName());
            assertNotSame(first, second);
        }
    }

    @Test
    public void testUnregisteredFactoryReturnsNullForFallback() {
        assertNull(DatawaveTypeIndex.createType(0));
        assertNull(DatawaveTypeIndex.createType(-3));
        assertNull(DatawaveTypeIndex.createType(100));
    }

}
