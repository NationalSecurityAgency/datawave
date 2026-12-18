package datawave.query.tables.content;

import static datawave.microservice.query.QueryParameters.QUERY_STRING;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Set;
import java.util.TreeSet;

import org.apache.accumulo.core.client.AccumuloClient;
import org.apache.accumulo.core.client.BatchScanner;
import org.apache.accumulo.core.client.IteratorSetting;
import org.apache.accumulo.core.client.ScannerBase;
import org.apache.accumulo.core.client.TableNotFoundException;
import org.apache.accumulo.core.data.Key;
import org.apache.accumulo.core.data.Range;
import org.apache.accumulo.core.data.Value;
import org.apache.accumulo.core.iterators.user.RegExFilter;
import org.apache.accumulo.core.security.Authorizations;
import org.apache.commons.lang.StringUtils;
import org.apache.log4j.Logger;

import com.google.common.collect.Lists;

import datawave.core.common.connection.AccumuloConnectionFactory;
import datawave.core.query.configuration.GenericQueryConfiguration;
import datawave.core.query.logic.BaseQueryLogic;
import datawave.core.query.logic.CheckpointableQueryLogic;
import datawave.core.query.logic.QueryCheckpoint;
import datawave.core.query.logic.QueryKey;
import datawave.core.query.logic.QueryLogicTransformer;
import datawave.microservice.query.Query;
import datawave.microservice.query.QueryImpl.Parameter;
import datawave.query.Constants;
import datawave.query.QueryParameters;
import datawave.query.config.ContentQueryConfiguration;
import datawave.query.tables.ScannerFactory;
import datawave.query.transformer.ContentQueryTransformer;
import datawave.table.constants.ColumnFamilyConstants;
import datawave.webservice.query.exception.QueryException;

/**
 * This query table implementation returns a QueryResults object that contains documents from the Shard table. The query will contain the shard id, datatype,
 * and UID of each desired event so that we can seek directly to its respective document. Each document is stored as base64 compressed binary in the Accumulo
 * table. We will decompress the data so that it is base64 encoded binary data in the QueryResults object.
 * <p>
 * The query that needs to be passed to the web service is:
 *
 * <pre>
 *     DOCUMENT:shardId/datatype/uid [DOCUMENT:shardId/datatype/uid]*
 * </pre>
 *
 * The optional parameter content.view.name can be used to retrieve an alternate view of the document, assuming one is stored with that name. The optional
 * parameter content.view.all can be used to retrieve all documents for the parent and children Both optional parameters can be used together. Content queries
 * accept up to 100 record IDs by default. The server-side content.query.max.ids setting controls this limit, which is enforced during request validation and
 * before building scan ranges.
 */
public class ContentQueryLogic extends BaseQueryLogic<Entry<Key,Value>> implements CheckpointableQueryLogic {

    private static final Logger log = Logger.getLogger(ContentQueryLogic.class);

    public static final String MAX_IDS = "content.query.max.ids";
    private static final String PARENT_ONLY = "\1";
    private static final String ALL = "\u10FFFF";

    private int queryThreads = 100;
    private int maxIds = 100;
    ScannerFactory scannerFactory;
    String viewName = null;
    private boolean decodeView = false;

    private ContentQueryConfiguration config;
    private String parsedQuery;
    private List<RecordId> parsedRecordIds;

    public ContentQueryLogic() {
        super();
    }

    public ContentQueryLogic(final ContentQueryLogic contentQueryLogic) {
        super(contentQueryLogic);
        this.queryThreads = contentQueryLogic.queryThreads;
        this.maxIds = contentQueryLogic.maxIds;
        this.scannerFactory = contentQueryLogic.scannerFactory;
        this.viewName = contentQueryLogic.viewName;
    }

    /**
     * This method calls the base logic's close method, and then attempts to close all batch scanners tracked by the scanner factory, if it is not null.
     */
    @Override
    public void close() {
        super.close();
        final ScannerFactory factory = this.scannerFactory;
        if (null == factory) {
            log.debug("ScannerFactory is null; not closing it.");
        } else {
            int nClosed = 0;
            factory.lockdown();
            for (final ScannerBase bs : factory.currentScanners()) {
                factory.close(bs);
                ++nClosed;
            }
            if (log.isDebugEnabled())
                log.debug("Cleaned up " + nClosed + " batch scanners associated with this query logic.");
        }
    }

    @Override
    public GenericQueryConfiguration initialize(final AccumuloClient client, final Query settings, final Set<Authorizations> auths) throws Exception {
        final List<RecordId> recordIds = loadRecordIds(settings.getQuery());
        clearParsedRecordIds();

        // Initialize the config and scanner factory
        // NOTE: This needs to set the class-level config object. Do not use a local instance!
        config = new ContentQueryConfiguration(this, settings);
        config.setClient(client);
        config.setAuthorizations(auths);

        this.scannerFactory = new ScannerFactory(config);

        // Re-assign the view name if specified via params
        Parameter p = settings.findParameter(QueryParameters.CONTENT_VIEW_NAME);
        if (null != p && !StringUtils.isEmpty(p.getParameterValue())) {
            this.viewName = p.getParameterValue();
        }

        // Decide whether or not to include the content of child events
        String end;
        p = settings.findParameter(QueryParameters.CONTENT_VIEW_ALL);
        if ((null != p) && (null != p.getParameterValue()) && StringUtils.isNotBlank(p.getParameterValue())) {
            end = ALL;
        } else {
            end = PARENT_ONLY;
        }

        p = settings.findParameter(QueryParameters.DECODE_VIEW);
        if ((null != p) && (null != p.getParameterValue())) {
            this.decodeView = Boolean.parseBoolean(p.getParameterValue());
        }

        // Configure ranges
        final Collection<Range> ranges = createRanges(recordIds, end);
        config.setRanges(ranges);

        return config;
    }

    public void setQueryThreads(int queryThreads) {
        this.queryThreads = queryThreads;
    }

    public int getMaxIds() {
        return maxIds;
    }

    public void setMaxIds(int maxIds) {
        if (maxIds <= 0) {
            throw new IllegalArgumentException(MAX_IDS + " must be a positive integer");
        }
        this.maxIds = maxIds;
        clearParsedRecordIds();
    }

    @Override
    public void validate(Map<String,List<String>> parameters) {
        super.validate(parameters);
        List<String> queries = parameters.get(QUERY_STRING);
        if (queries != null && !queries.isEmpty() && queries.get(0) != null) {
            loadRecordIds(queries.get(0));
        }
    }

    @Override
    public void setupQuery(GenericQueryConfiguration genericConfig) throws Exception {
        if (!(genericConfig instanceof ContentQueryConfiguration)) {
            throw new QueryException("Did not receive a ContentQueryConfiguration instance!!");
        }

        final ContentQueryConfiguration config = (ContentQueryConfiguration) genericConfig;

        try {
            final BatchScanner scanner = this.scannerFactory.newScanner(config.getTableName(), config.getAuthorizations(), this.queryThreads,
                            config.getQuery());
            scanner.setRanges(config.getRanges());

            if (null != this.viewName) {
                final IteratorSetting cfg = new IteratorSetting(50, this.viewName, RegExFilter.class);
                RegExFilter.setRegexs(cfg, null, null, this.viewName, null, false, true);
                scanner.addScanIterator(cfg);
            }

            this.iterator = scanner.iterator();
            this.scanner = scanner;

        } catch (TableNotFoundException e) {
            throw new RuntimeException("Table not found: " + this.getTableName(), e);
        }
    }

    /**
     * Reuses the IDs parsed during validation when initialization receives the same query on this logic instance.
     */
    private List<RecordId> loadRecordIds(String query) {
        if (parsedQuery == null || !parsedQuery.equals(query)) {
            clearParsedRecordIds();
            parsedRecordIds = parseRecordIds(query);
            parsedQuery = query;
        }
        return parsedRecordIds;
    }

    private void clearParsedRecordIds() {
        parsedQuery = null;
        parsedRecordIds = null;
    }

    private List<RecordId> parseRecordIds(String query) {
        List<RecordId> recordIds = new ArrayList<>();
        int count = 0;
        int start = 0;
        boolean malformed = false;
        while (start < query.length()) {
            // Skip leading characters removed by String.trim(), including spaces between terms.
            while (start < query.length() && query.charAt(start) <= ' ') {
                start++;
            }
            if (start == query.length()) {
                break;
            }
            if (++count > maxIds) {
                throw new IllegalArgumentException("Query has requested greater than " + MAX_IDS + " of " + maxIds + " record IDs");
            }

            int end = query.indexOf(' ', start);
            if (end < 0) {
                end = query.length();
            }
            // After a malformed ID, keep counting so the limit error takes precedence.
            if (!malformed) {
                RecordId id = parseRecordId(query.substring(start, end).trim());
                if (id == null) {
                    malformed = true;
                } else {
                    recordIds.add(id);
                }
            }
            start = end + 1;
        }

        if (malformed) {
            throw new IllegalArgumentException("Each space-delimited term should be of the form 'DOCUMENT:shardId/datatype/eventUID'.");
        }
        if (count == 0) {
            throw new IllegalArgumentException("At least one term is required of the form 'DOCUMENT:shardId/datatype/eventUID'.");
        }
        return recordIds;
    }

    private static RecordId parseRecordId(String term) {
        int fieldSeparation = term.indexOf(':');
        final String valueIdentifier = fieldSeparation > 0 ? term.substring(fieldSeparation + 1) : term;

        // ContentQueryTransformer extracts the identifier later.
        int idSeparation = valueIdentifier.indexOf('!');
        final String value = idSeparation > 0 ? valueIdentifier.substring(0, idSeparation) : valueIdentifier;
        final String[] parts = value.split("/");
        return parts.length == 3 ? new RecordId(parts[0], parts[1], parts[2]) : null;
    }

    private static Collection<Range> createRanges(List<RecordId> recordIds, String endKeyTerminator) {
        final Set<Range> ranges = new TreeSet<>();
        final String cf = ColumnFamilyConstants.FULL_CONTENT;
        for (RecordId id : recordIds) {
            log.debug("Received pieces: " + id.row + ", " + id.datatype + ", " + id.uid);

            final String cq = id.datatype + Constants.NULL_BYTE_STRING + id.uid;
            final Key startKey = new Key(id.row, cf, cq + Constants.NULL_BYTE_STRING);
            final Key endKey = new Key(id.row, cf, cq + endKeyTerminator);
            final Range range = new Range(startKey, true, endKey, false);
            ranges.add(range);
            log.debug("Adding range: " + range);
        }
        return ranges;
    }

    private static final class RecordId {
        private final String row;
        private final String datatype;
        private final String uid;

        private RecordId(String row, String datatype, String uid) {
            this.row = row;
            this.datatype = datatype;
            this.uid = uid;
        }
    }

    @Override
    public AccumuloConnectionFactory.Priority getConnectionPriority() {
        return AccumuloConnectionFactory.Priority.NORMAL;
    }

    @Override
    public QueryLogicTransformer getTransformer(Query settings) {
        return new ContentQueryTransformer(settings, this.markingFunctions, this.responseObjectFactory, this.decodeView);
    }

    @Override
    public Object clone() throws CloneNotSupportedException {
        return new ContentQueryLogic(this);
    }

    public int getQueryThreads() {
        return this.queryThreads;
    }

    @Override
    public Set<String> getOptionalQueryParameters() {
        Set<String> params = new TreeSet<>();
        params.add(QueryParameters.CONTENT_VIEW_NAME);
        params.add(QueryParameters.CONTENT_VIEW_ALL);
        return params;
    }

    @Override
    public Set<String> getRequiredQueryParameters() {
        return Collections.emptySet();
    }

    @Override
    public Set<String> getExampleQueries() {
        return Collections.emptySet();
    }

    @Override
    public ContentQueryConfiguration getConfig() {
        if (this.config == null) {
            this.config = ContentQueryConfiguration.create();
        }

        return this.config;
    }

    @Override
    public boolean isCheckpointable() {
        return getConfig().isCheckpointable();
    }

    @Override
    public void setCheckpointable(boolean checkpointable) {
        getConfig().setCheckpointable(checkpointable);
    }

    @Override
    public List<QueryCheckpoint> checkpoint(QueryKey queryKey) {
        if (!isCheckpointable()) {
            throw new UnsupportedOperationException("Cannot checkpoint a query that is not checkpointable.  Try calling setCheckpointable(true) first.");
        }

        // if we have started returning results, then capture the state of the query data objects
        if (this.iterator != null) {
            List<QueryCheckpoint> checkpoints = Lists.newLinkedList();
            for (Range range : ((ContentQueryConfiguration) getConfig()).getRanges()) {
                checkpoints.add(new ContentQueryCheckpoint(queryKey, Collections.singletonList(range)));
            }
            return checkpoints;
        }
        // otherwise we still need to plan or there are no results
        else {
            return Lists.newArrayList(new QueryCheckpoint(queryKey));
        }
    }

    @Override
    public QueryCheckpoint updateCheckpoint(QueryCheckpoint checkpoint) {
        // for the content query logic, the query data objects automatically get updated with
        // the last result returned, so the checkpoint should already be updated!
        return checkpoint;
    }

    @Override
    public void setupQuery(AccumuloClient client, GenericQueryConfiguration config, QueryCheckpoint checkpoint) throws Exception {
        ContentQueryConfiguration contentQueryConfig = (ContentQueryConfiguration) config;
        contentQueryConfig.setRanges(((ContentQueryCheckpoint) checkpoint).getRanges());
        contentQueryConfig.setClient(client);

        scannerFactory = new ScannerFactory(client);

        setupQuery(contentQueryConfig);
    }
}
