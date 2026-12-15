package datawave.ingest.metadata;

/**
 * Map key made of three strings, used by {@link MetadataCounterGroup} and {@link MetadataWithMostRecentDate} in place of the three strings concatenated.
 * <p>
 * Two keys are equal only when all three parts are equal, so parts that concatenate to the same string, such as {@code ("ab", "c")} and {@code ("a", "bc")}, no
 * longer share an entry. The hash is still the hash of the concatenated string, computed from the parts' own hashes, which {@link String} caches. A lookup
 * therefore neither builds nor hashes a new string, and a map keyed this way keeps the iteration order it had with the concatenated keys.
 * <p>
 * Instances are mutable so that a map owner can reuse one as a lookup probe. A key that has been stored in a map must not be changed. Not thread-safe, like the
 * maps that use it.
 */
final class MetadataKey {

    /** 31 to the power of the index, in int arithmetic, for the string lengths metadata keys usually have. */
    private static final int[] POWERS_OF_31 = new int[64];

    static {
        int power = 1;
        for (int i = 0; i < POWERS_OF_31.length; i++) {
            POWERS_OF_31[i] = power;
            power *= 31;
        }
    }

    private String first;
    private String second;
    private String third;
    private int hash;

    /**
     * Set the parts of this key.
     *
     * @param first
     *            the first part; must not be null
     * @param second
     *            the second part; must not be null
     * @param third
     *            the third part; must not be null
     * @return this key
     */
    MetadataKey set(String first, String second, String third) {
        this.first = first;
        this.second = second;
        this.third = third;
        // String.hashCode of first + second + third: each part's hash is shifted left by 31^(length of what follows it)
        this.hash = (first.hashCode() * powerOf31(second.length()) + second.hashCode()) * powerOf31(third.length()) + third.hashCode();
        return this;
    }

    /**
     * @return a new key with the same parts, for storing in a map while this one stays in use as a probe
     */
    MetadataKey copy() {
        MetadataKey copy = new MetadataKey();
        copy.first = first;
        copy.second = second;
        copy.third = third;
        copy.hash = hash;
        return copy;
    }

    private static int powerOf31(int exponent) {
        if (exponent < POWERS_OF_31.length) {
            return POWERS_OF_31[exponent];
        }
        int result = 1;
        int base = 31;
        for (int e = exponent; e > 0; e >>>= 1) {
            if ((e & 1) != 0) {
                result *= base;
            }
            base *= base;
        }
        return result;
    }

    @Override
    public int hashCode() {
        return hash;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof MetadataKey)) {
            return false;
        }
        MetadataKey other = (MetadataKey) o;
        return hash == other.hash && first.equals(other.first) && second.equals(other.second) && third.equals(other.third);
    }

    @Override
    public String toString() {
        return "[" + first + ", " + second + ", " + third + "]";
    }
}
