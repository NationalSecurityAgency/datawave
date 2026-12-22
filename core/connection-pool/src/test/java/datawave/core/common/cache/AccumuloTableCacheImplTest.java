package datawave.core.common.cache;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.curator.test.InstanceSpec;
import org.apache.curator.test.QuorumConfigBuilder;
import org.apache.curator.test.TestingZooKeeperServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.core.common.connection.AccumuloConnectionFactory;
import datawave.core.common.result.TableCacheDescription;

/**
 * Tests the checks on running loads in {@link AccumuloTableCacheImpl#submitReloadTasks()}.
 */
public class AccumuloTableCacheImplTest {
    private static final String TABLE = "testTable";

    private TestingZooKeeperServer testingZooKeeperServer;
    private ExecutorService executorService;
    private AccumuloTableCacheImpl tableCache;

    @BeforeEach
    public void setUp() throws Exception {
        InstanceSpec spec = new InstanceSpec(null, -1, -1, -1, true, -1);
        testingZooKeeperServer = new TestingZooKeeperServer(new QuorumConfigBuilder(spec));
        testingZooKeeperServer.start();

        executorService = mock(ExecutorService.class);
        // @formatter:off
        AccumuloTableCacheProperties properties = new AccumuloTableCacheProperties()
            .withZookeepers(spec.getConnectString())
            .withTableNames(Collections.singletonList(TABLE))
            .withPoolName("WAREHOUSE")
            .withEvictionReaperIntervalInSeconds(30)
            .withNumLocks(300)
            .withMaxRetries(10)
            .withTableCacheMaxLoadTime(50)
            .withTableCacheMaxLoadTimeTimeUnit(TimeUnit.MILLISECONDS);
        // @formatter:on
        tableCache = new AccumuloTableCacheImpl(executorService, properties);
        tableCache.setConnectionFactory(mock(AccumuloConnectionFactory.class));
    }

    @AfterEach
    public void tearDown() throws Exception {
        tableCache.close();
        testingZooKeeperServer.close();
    }

    @Test
    public void testStuckLoadIsCancelledAndResubmitted() throws Exception {
        @SuppressWarnings("unchecked")
        Future<Boolean> stuck = mock(Future.class);
        @SuppressWarnings("unchecked")
        Future<Boolean> retry = mock(Future.class);
        when(executorService.submit(any(Callable.class))).thenReturn(stuck, retry);

        tableCache.submitReloadTasks();
        verify(executorService, times(1)).submit(any(Callable.class));

        // let the load exceed the max load time
        Thread.sleep(100);
        tableCache.submitReloadTasks();

        verify(stuck).cancel(true);
        verify(executorService, times(2)).submit(any(Callable.class));
        assertTrue(isRefreshing());
    }

    @Test
    public void testLoadWithinMaxLoadTimeIsNotCancelled() throws Exception {
        tableCache.close();
        InstanceSpec spec = testingZooKeeperServer.getInstanceSpec();
        AccumuloTableCacheProperties properties = new AccumuloTableCacheProperties().withZookeepers(spec.getConnectString())
                        .withTableNames(Collections.singletonList(TABLE)).withPoolName("WAREHOUSE").withEvictionReaperIntervalInSeconds(30).withNumLocks(300)
                        .withMaxRetries(10);
        tableCache = new AccumuloTableCacheImpl(executorService, properties);
        tableCache.setConnectionFactory(mock(AccumuloConnectionFactory.class));

        @SuppressWarnings("unchecked")
        Future<Boolean> running = mock(Future.class);
        when(executorService.submit(any(Callable.class))).thenReturn(running);

        tableCache.submitReloadTasks();
        tableCache.submitReloadTasks();

        verify(running, never()).cancel(anyBoolean());
        verify(executorService, times(1)).submit(any(Callable.class));
        assertTrue(isRefreshing());
    }

    @Test
    public void testFailedLoadIsSurfacedAndResubmitted() throws Exception {
        @SuppressWarnings("unchecked")
        Future<Boolean> failed = mock(Future.class);
        when(failed.isDone()).thenReturn(true);
        when(failed.get()).thenThrow(new ExecutionException(new IllegalStateException("scan failed")));
        @SuppressWarnings("unchecked")
        Future<Boolean> retry = mock(Future.class);
        when(executorService.submit(any(Callable.class))).thenReturn(failed, retry);

        tableCache.submitReloadTasks();
        tableCache.submitReloadTasks();

        verify(failed).get();
        verify(executorService, times(2)).submit(any(Callable.class));
        assertTrue(isRefreshing());
        assertFalse(tableCache.isAvailable());
    }

    private boolean isRefreshing() {
        for (TableCacheDescription description : tableCache.getTableCaches()) {
            if (TABLE.equals(description.getTableName())) {
                return description.getCurrentlyRefreshing();
            }
        }
        return false;
    }
}
