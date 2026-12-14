package datawave.query.attributes;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import datawave.query.common.grouping.GroupingAttribute;

/**
 * A utility class that returns an index for a given Datawave {@link Attribute}
 */
public final class DatawaveAttributeIndex {

    private DatawaveAttributeIndex() {
        // static utility
    }

    private static final Map<String,Integer> classNameIndex = new HashMap<>();
    private static final Map<Integer,Supplier<Attribute<?>>> attributeFactories = new HashMap<>();
    static {
        register(1, AttributeBag.class, null);
        register(2, Attributes.class, Attributes::new);
        register(3, Cardinality.class, null);
        register(4, Content.class, Content::new);
        register(5, DiacriticContent.class, null);
        // skip Document
        register(6, DocumentKey.class, DocumentKey::new);
        register(7, GeoPoint.class, null);
        register(8, Geometry.class, null);
        register(9, GroupingAttribute.class, null);
        register(10, IpAddress.class, null);
        register(11, Latitude.class, null);
        register(12, Longitude.class, null);
        register(13, Metadata.class, null);
        register(14, Numeric.class, Numeric::new);
        register(15, PreNormalizedAttribute.class, PreNormalizedAttribute::new);
        register(16, TimingMetadata.class, null);
        register(17, TypeAttribute.class, TypeAttribute::new);
        register(18, WaitWindowExceededMetadata.class, null);
    }

    private static void register(int index, Class<?> type, Supplier<Attribute<?>> factory) {
        classNameIndex.put(type.getTypeName(), index);
        if (factory != null) {
            attributeFactories.put(index, factory);
        }
    }

    private static final Map<Integer,String> indexToClassName = classNameIndex.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));

    /**
     * Get the number of registered built-in attributes.
     *
     * @return the number of registered attributes
     */
    public static int size() {
        return classNameIndex.size();
    }

    /**
     * Get the index of the provided {@link Attribute} class name
     *
     * @param className
     *            the attribute name
     * @return the index of the attribute name, or zero if no such attribute exists
     */
    public static int getAttributeIndex(String className) {
        return classNameIndex.getOrDefault(className, 0);
    }

    /**
     * Get the {@link Attribute} name associated with the provided index
     *
     * @param index
     *            the index
     * @return the Attribute name or null if no such type name exists
     */
    public static String getAttributeClassName(int index) {
        return indexToClassName.get(index);
    }

    /**
     * Construct a registered built-in value, or return null so the reader can use its existing class-name fallback.
     *
     * @param index
     *            the existing wire index
     * @return a new instance, or null when no direct factory is registered
     */
    public static Attribute<?> createAttribute(int index) {
        Supplier<Attribute<?>> factory = attributeFactories.get(index);
        return factory == null ? null : factory.get();
    }
}
