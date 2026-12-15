package datawave.ingest.metadata;

import java.util.Collection;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Text;

import com.google.common.base.Objects;

public class MetadataWithMostRecentDate {
    public static final String IGNORED_NORMALIZER_CLASS = null;
    private final Text columnFamily;
    private Map<MetadataKey,Components> mostRecentDates = new HashMap<>();
    // reused for every lookup, so that updating an existing entry allocates nothing
    private final MetadataKey probe = new MetadataKey();

    public MetadataWithMostRecentDate(Text columnFamily) {
        this.columnFamily = columnFamily;
    }

    public void createOrUpdate(String fieldName, String dataTypeOutputName, String normalizerClassName, long eventDate) {
        // the same treatment of null parts as the old concatenated key: a null name became "null", and a null normalizer was left out
        MetadataKey key = probe.set(String.valueOf(fieldName), String.valueOf(dataTypeOutputName), null == normalizerClassName ? "" : normalizerClassName);
        Components value = mostRecentDates.get(key);
        if (null == value) {
            mostRecentDates.put(key.copy(), new Components(fieldName, dataTypeOutputName, normalizerClassName, eventDate));
        } else if (eventDate > value.getMostRecentDate()) {
            value.setMostRecentDate(eventDate);
        }
    }

    public Collection<Components> entries() {
        return mostRecentDates.values();
    }

    public void clear() {
        mostRecentDates.clear();
    }

    public Text getColumnFamily() {
        return columnFamily;
    }

    static class Components {
        private final String fieldName;
        private final String dataTypeOutputName;
        private final String normalizerClassName;
        private long mostRecentDate;

        public Components(String fieldName, String dataTypeOutputName, String normalizerClassName, long eventDate) {
            this.fieldName = fieldName;
            this.dataTypeOutputName = dataTypeOutputName;
            this.normalizerClassName = normalizerClassName;
            this.mostRecentDate = eventDate;
        }

        public String getFieldName() {
            return fieldName;
        }

        public String getDataType() {
            return dataTypeOutputName;
        }

        public String getNormalizerClassName() {
            return normalizerClassName;
        }

        public long getMostRecentDate() {
            return mostRecentDate;
        }

        public void setMostRecentDate(long dateToUse) {
            this.mostRecentDate = dateToUse;
        }

        @Override
        public int hashCode() {
            int hashcode = (fieldName + dataTypeOutputName + (null != normalizerClassName ? normalizerClassName : "")).hashCode();
            hashcode += (int) (mostRecentDate ^ (mostRecentDate >>> 32));
            return hashcode;
        }

        @Override
        public boolean equals(Object o) {
            if (!(o instanceof Components)) {
                return false;
            }
            Components other = (Components) o;
            return Objects.equal(dataTypeOutputName, other.dataTypeOutputName) && Objects.equal(fieldName, other.fieldName)
                            && Objects.equal(normalizerClassName, other.normalizerClassName) && this.mostRecentDate == other.mostRecentDate;
        }
    }
}
