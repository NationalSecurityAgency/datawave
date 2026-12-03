package datawave.query.testframework;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.io.IOException;
import java.io.Reader;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Date;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import au.com.bytecode.opencsv.CSVReader;
import datawave.query.testframework.CitiesDataType.CityField;

/**
 * Provides a mapping of the raw ingest data for query analysis. This will allow dynamic calculation of expected results and modification of the test data
 * without impacting the test cases. Each entry in the file will be transformed to a POJO entry.
 * <p>
 * </p>
 * This class is immutable.
 */
public class CityDataManager extends AbstractDataManager {

    private static final Logger log = LoggerFactory.getLogger(CityDataManager.class);
    private static CityDataManager INSTANCE = new CityDataManager();

    private CityDataManager() {
        super(CityField.EVENT_ID.name(), CityField.START_DATE.name(), CityField.getFieldsMetadata());
    }

    public static CityDataManager getInstance() {
        return INSTANCE;
    }

    public static synchronized CityDataManager newInstance() {
        INSTANCE = new CityDataManager();
        return INSTANCE;
    }

    @Override
    public void addTestData(final URI file, final String datatype, final Set<String> indexes) throws IOException {
        assertFalse(this.rawData.containsKey(datatype), "datatype has already been configured(" + datatype + ")");
        try (final Reader reader = Files.newBufferedReader(Paths.get(file)); final CSVReader csv = new CSVReader(reader, ',', '\"', '\0')) {
            String[] data;
            int count = 0;
            Set<RawData> cityData = new HashSet<>();
            while (null != (data = csv.readNext())) {
                final RawData raw = new CityRawData(datatype, data);
                cityData.add(raw);
                count++;
            }
            this.rawData.put(datatype, cityData);
            this.rawDataIndex.put(datatype, indexes);
            log.info("city test data(" + file + ") count(" + count + ")");
        }
    }

    @Override
    public List<String> getHeaders() {
        return CityField.headers();
    }

    private Set<RawData> getRawData(final Set<RawData> rawData, final Date start, final Date end) {
        final Set<RawData> data = new HashSet<>(this.rawData.size());
        final Set<String> shards = this.shardValues.getShardRange(start, end);
        for (final RawData raw : rawData) {
            String id = raw.getValue(CityField.START_DATE.name());
            if (shards.contains(id)) {
                data.add(raw);
            }
        }

        return data;
    }

    /**
     * POJO for a single raw data entry.
     */
    private static class CityRawData extends BaseRawData {
        CityRawData(final String datatype, final String fields[]) {
            super(datatype, fields, CityField.headers(), CityField.getFieldsMetadata());
            assertEquals(CityField.headers().size(), fields.length, "city ingest data field count is invalid");
        }
    }
}
