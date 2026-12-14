package datawave.query.attributes;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;

import org.junit.jupiter.api.Test;

import datawave.query.common.grouping.GroupingAttribute;

class DatawaveAttributeIndexTest {
    @Test
    void preservesExistingWireIds() {
        Class<?>[] expected = {AttributeBag.class, Attributes.class, Cardinality.class, Content.class, DiacriticContent.class, DocumentKey.class,
                GeoPoint.class, Geometry.class, GroupingAttribute.class, IpAddress.class, Latitude.class, Longitude.class, Metadata.class, Numeric.class,
                PreNormalizedAttribute.class, TimingMetadata.class, TypeAttribute.class, WaitWindowExceededMetadata.class};
        assertEquals(expected.length, DatawaveAttributeIndex.size(), "Update the wire compatibility list when registering an attribute");
        for (int index = 1; index <= expected.length; index++) {
            assertEquals(expected[index - 1].getName(), DatawaveAttributeIndex.getAttributeClassName(index));
            assertEquals(index, DatawaveAttributeIndex.getAttributeIndex(expected[index - 1].getName()));
        }
    }

    @Test
    void factoriesMatchWireIdsAndCreateIndependentAttributes() {
        for (int index : new int[] {2, 4, 6, 14, 15, 17}) {
            Attribute<?> first = DatawaveAttributeIndex.createAttribute(index);
            Attribute<?> second = DatawaveAttributeIndex.createAttribute(index);
            assertEquals(DatawaveAttributeIndex.getAttributeClassName(index), first.getClass().getName());
            assertNotSame(first, second);
        }
    }

    @Test
    void otherIdsRetainClassNameFallback() {
        for (int index : new int[] {-3, 0, 1, 3, 5, 7, 8, 9, 10, 11, 12, 13, 16, 18, 100}) {
            assertNull(DatawaveAttributeIndex.createAttribute(index));
        }
        assertEquals(0, DatawaveAttributeIndex.getAttributeIndex(DocumentConstructionTest.ExtensionContent.class.getName()));
    }
}
