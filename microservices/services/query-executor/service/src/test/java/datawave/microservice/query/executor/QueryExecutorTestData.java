package datawave.microservice.query.executor;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.log4j.Logger;

import datawave.query.testframework.AccumuloSetupExtension;
import datawave.query.testframework.DataTypeHadoopConfig;
import datawave.query.testframework.FileType;

public final class QueryExecutorTestData {
    private QueryExecutorTestData() {}

    public static AccumuloClient loadTables(DataTypeHadoopConfig dataType, Logger log) throws Exception {
        var setup = AccumuloSetupExtension.create();
        // Spring creates the client bean. The extension only needs a temporary directory while loading the tables.
        setup.beforeAll(null);
        try {
            setup.setData(FileType.CSV, dataType);
            return setup.loadTables(log);
        } finally {
            setup.afterAll(null);
        }
    }
}
