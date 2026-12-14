package datawave.data.type;

import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

/**
 * A utility class that returns an index for a given Datawave {@link Type}
 */
public final class DatawaveTypeIndex {

    private DatawaveTypeIndex() {
        // static utility
    }

    private static final Map<String,Integer> classNameIndex = new HashMap<>();
    private static final Map<Integer,Supplier<Type<?>>> typeFactories = new HashMap<>();
    static {
        register(1, DateType.class, DateType::new);
        register(2, GeoLatType.class, GeoLatType::new);
        register(3, GeoLonType.class, GeoLonType::new);
        register(4, GeometryType.class, GeometryType::new);
        register(5, GeoType.class, GeoType::new);
        register(6, HexStringType.class, HexStringType::new);
        register(7, HitTermType.class, HitTermType::new);
        register(8, IpAddressType.class, IpAddressType::new);
        register(9, IpV4AddressType.class, IpV4AddressType::new);
        register(10, LcNoDiacriticsListType.class, LcNoDiacriticsListType::new);
        register(11, LcNoDiacriticsType.class, LcNoDiacriticsType::new);
        register(12, LcType.class, LcType::new);
        register(13, MacAddressType.class, MacAddressType::new);
        register(14, NoOpType.class, NoOpType::new);
        register(15, NumberListType.class, NumberListType::new);
        register(16, NumberType.class, NumberType::new);
        register(17, PointType.class, PointType::new);
        register(18, RawDateType.class, RawDateType::new);
        register(19, StringType.class, StringType::new);
        register(20, TrimLeadingZerosType.class, TrimLeadingZerosType::new);
    }

    private static void register(int index, Class<?> type, Supplier<Type<?>> factory) {
        classNameIndex.put(type.getTypeName(), index);
        if (factory != null) {
            typeFactories.put(index, factory);
        }
    }

    private static final Map<Integer,String> indexToClassName = classNameIndex.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getValue, Map.Entry::getKey));

    /**
     * Get the number of registered built-in types.
     *
     * @return the number of registered types
     */
    public static int size() {
        return classNameIndex.size();
    }

    /**
     * Get the index for the provided {@link Type} name
     *
     * @param className
     *            the Type name
     * @return the index for the Type name, or zero if no such Type exists
     */
    public static int getIndexForTypeName(String className) {
        return classNameIndex.getOrDefault(className, 0);
    }

    /**
     * Get the {@link Type} name associated with the provided index
     *
     * @param index
     *            the index
     * @return the Type name or null if no such type name exists
     */
    public static String getTypeNameForIndex(int index) {
        return indexToClassName.get(index);
    }

    /**
     * Construct a registered built-in value, or return null so the reader can use its existing class-name fallback.
     *
     * @param index
     *            the existing wire index
     * @return a new instance, or null when no direct factory is registered
     */
    public static Type<?> createType(int index) {
        Supplier<Type<?>> factory = typeFactories.get(index);
        return factory == null ? null : factory.get();
    }
}
