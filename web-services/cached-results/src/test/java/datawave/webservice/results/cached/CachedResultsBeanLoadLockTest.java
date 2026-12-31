package datawave.webservice.results.cached;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import javax.ejb.EJBContext;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Spy;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.test.util.ReflectionTestUtils;

import datawave.core.common.connection.AccumuloConnectionFactory;
import datawave.core.query.logic.QueryLogic;
import datawave.microservice.query.QueryImpl;
import datawave.microservice.querymetric.BaseQueryMetric;
import datawave.security.authorization.DatawavePrincipal;
import datawave.webservice.common.exception.DatawaveWebApplicationException;
import datawave.webservice.query.cache.QueryCache;
import datawave.webservice.query.exception.DatawaveErrorCode;
import datawave.webservice.query.exception.QueryException;
import datawave.webservice.query.limit.QueryLimiter;
import datawave.webservice.query.limit.QueryLimiterResponse;
import datawave.webservice.query.runner.AccumuloConnectionRequestBean;
import datawave.webservice.query.runner.RunningQuery;

/**
 * Verifies that a rejected duplicate call to load() does not release the lock held by the call that is still loading the query.
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class CachedResultsBeanLoadLockTest {

    private static final long TIMEOUT_SECONDS = 30;

    @Mock
    private EJBContext ctx;
    @Mock
    private AccumuloConnectionFactory connectionFactory;
    @Mock
    private AccumuloConnectionRequestBean accumuloConnectionRequestBean;
    @Mock
    private QueryCache runningQueryCache;
    @Mock
    private QueryLimiter queryLimiter;
    @Mock
    private CachedResultsConfiguration cachedResultsConfiguration;
    @Mock
    private RunningQuery runningQuery;
    @Mock
    private QueryLogic<Object> logic;

    @Spy
    @InjectMocks
    private CachedResultsBean bean;

    private final String queryId = UUID.randomUUID().toString();
    private final CountDownLatch loading = new CountDownLatch(1);
    private final CountDownLatch finishLoading = new CountDownLatch(1);
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @BeforeEach
    public void setup() throws Exception {
        DatawavePrincipal principal = new DatawavePrincipal("testUser");
        when(ctx.getCallerPrincipal()).thenReturn(principal);

        QueryImpl settings = new QueryImpl();
        settings.setId(UUID.fromString(queryId));
        settings.setOwner(principal.getShortName());
        settings.setQueryName("testQuery");
        settings.setQueryLogicName("testLogic");

        BaseQueryMetric metric = mock(BaseQueryMetric.class);
        when(metric.duplicate()).thenReturn(metric);

        doReturn(logic).when(runningQuery).getLogic();
        when(runningQuery.getSettings()).thenReturn(settings);
        when(runningQuery.getMetric()).thenReturn(metric);
        when(runningQueryCache.get(queryId)).thenReturn(runningQuery);

        when(logic.isQueryLimiterEnabled()).thenReturn(true);
        when(logic.clone()).thenReturn(logic);
        when(queryLimiter.checkLimits(any(), any(), any())).thenReturn(QueryLimiterResponse.hasNotMetLimit());

        // hold the first load after it has taken the lock, then fail it
        when(connectionFactory.getTrackingMap(any())).thenReturn(new HashMap<>());
        when(connectionFactory.getClient(any(), any(), any(), any())).thenAnswer(invocation -> {
            loading.countDown();
            assertTrue(finishLoading.await(TIMEOUT_SECONDS, TimeUnit.SECONDS));
            throw new IllegalStateException("load stopped by test");
        });

        doNothing().when(bean).persistByQueryId(any(), any(), any(), any(), any(), anyBoolean());
    }

    @AfterEach
    public void cleanup() {
        finishLoading.countDown();
        executor.shutdownNow();
        loadingQueries().remove(queryId);
        loadingQueryMap().remove(queryId);
    }

    @Test
    public void testLimitedDuplicateDoesNotReleaseLock() throws Exception {
        Future<?> firstLoad = startFirstLoad();

        when(queryLimiter.checkLimits(any(), any(), any())).thenReturn(QueryLimiterResponse.metLimit("limit met"));
        assertLoadFailsWith(DatawaveErrorCode.CONCURRENT_QUERY_LIMIT_EXCEEDED);
        assertFirstLoadStillTracked();

        // a further duplicate that is within the limits must still be locked out
        when(queryLimiter.checkLimits(any(), any(), any())).thenReturn(QueryLimiterResponse.hasNotMetLimit());
        assertLoadFailsWith(DatawaveErrorCode.QUERY_LOCKED_ERROR);

        assertLockReleasedWhenFinished(firstLoad);
    }

    @Test
    public void testLockedDuplicateDoesNotReleaseLock() throws Exception {
        Future<?> firstLoad = startFirstLoad();

        assertLoadFailsWith(DatawaveErrorCode.QUERY_LOCKED_ERROR);
        assertFirstLoadStillTracked();

        assertLockReleasedWhenFinished(firstLoad);
    }

    private Future<?> startFirstLoad() throws Exception {
        Future<?> firstLoad = executor.submit(() -> bean.load(queryId, "alias", "first"));
        assertTrue(loading.await(TIMEOUT_SECONDS, TimeUnit.SECONDS), "first load did not start");
        assertTrue(loadingQueries().contains(queryId));
        // load() registers the query for cancellation after it gets a client, so stand in for that here
        loadingQueryMap().put(queryId, runningQuery);
        return firstLoad;
    }

    private void assertLoadFailsWith(DatawaveErrorCode expected) {
        DatawaveWebApplicationException e = assertThrows(DatawaveWebApplicationException.class, () -> bean.load(queryId, "alias", "duplicate"));
        QueryException cause = (QueryException) e.getCause();
        assertEquals(expected.getErrorCode(), cause.getBottomQueryException().getErrorCode());
    }

    private void assertFirstLoadStillTracked() {
        assertTrue(loadingQueries().contains(queryId), "duplicate load released the lock");
        assertTrue(bean.isQueryLoading(queryId), "duplicate load made the first load impossible to cancel");
    }

    private void assertLockReleasedWhenFinished(Future<?> firstLoad) {
        finishLoading.countDown();
        ExecutionException e = assertThrows(ExecutionException.class, () -> firstLoad.get(TIMEOUT_SECONDS, TimeUnit.SECONDS));
        assertEquals("load stopped by test", e.getCause().getCause().getMessage());
        assertFalse(loadingQueries().contains(queryId));
        assertFalse(bean.isQueryLoading(queryId));
    }

    @SuppressWarnings("unchecked")
    private static Set<String> loadingQueries() {
        return (Set<String>) ReflectionTestUtils.getField(CachedResultsBean.class, "loadingQueries");
    }

    @SuppressWarnings("unchecked")
    private static Map<String,RunningQuery> loadingQueryMap() {
        return (Map<String,RunningQuery>) ReflectionTestUtils.getField(CachedResultsBean.class, "loadingQueryMap");
    }
}
