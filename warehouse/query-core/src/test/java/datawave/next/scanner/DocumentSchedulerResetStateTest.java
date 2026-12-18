package datawave.next.scanner;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.beans.Introspector;
import java.beans.PropertyDescriptor;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import datawave.core.query.configuration.QueryData;
import datawave.microservice.query.QueryImpl;
import datawave.query.config.ShardQueryConfiguration;

class DocumentSchedulerResetStateTest {
    @Test
    void copiesEveryTuningProperty() throws Exception {
        DocumentScannerConfig settings = new DocumentScannerConfig();
        // Exercise all writable scalar tuning properties so new settings cannot silently disappear on reset.
        for (PropertyDescriptor property : Introspector.getBeanInfo(DocumentScannerConfig.class).getPropertyDescriptors()) {
            if (property.getWriteMethod() == null || property.getName().equals("queryId")) {
                continue;
            }
            Class<?> type = property.getPropertyType();
            if (type == int.class) {
                property.getWriteMethod().invoke(settings, ((Integer) property.getReadMethod().invoke(settings)) + 7);
            } else if (type == long.class) {
                property.getWriteMethod().invoke(settings, ((Long) property.getReadMethod().invoke(settings)) + 17L);
            } else if (type == boolean.class) {
                property.getWriteMethod().invoke(settings, !((Boolean) property.getReadMethod().invoke(settings)));
            } else if (type == String.class) {
                property.getWriteMethod().invoke(settings, "configured-" + property.getName());
            }
        }
        DocumentScannerConfig copy = new DocumentScannerConfig(settings);
        for (PropertyDescriptor property : Introspector.getBeanInfo(DocumentScannerConfig.class).getPropertyDescriptors()) {
            Class<?> type = property.getPropertyType();
            if (property.getWriteMethod() != null && !property.getName().equals("queryId") && (type.isPrimitive() || type == String.class)) {
                assertEquals(property.getReadMethod().invoke(settings), property.getReadMethod().invoke(copy), property.getName());
            }
        }
    }

    @Test
    void resetDoesNotInheritOutstandingWorkOrStats() {
        ShardQueryConfiguration query = queryConfig();
        DocumentScheduler first = new DocumentScheduler(query);
        first.config.getNumSearchScans().set(2);
        first.config.getNumRetrievalScans().set(3);
        first.config.getQueryDataConsumerExecuting().set(true);
        first.config.getDocumentIdConsumerExecuting().set(true);
        first.config.setCandidateQueue(new LinkedBlockingQueue<>());
        first.config.setResults(new LinkedBlockingQueue<>());
        first.config.getStats().incrementTotalResultsReturned();

        // initialize() copies the shard configuration on reset while retaining its scanner-settings bean.
        ShardQueryConfiguration reset = new ShardQueryConfiguration(query);
        reset.setQuery(query.getQuery());
        DocumentScheduler restarted = new DocumentScheduler(reset);
        assertNotSame(first.config, restarted.config);
        assertNotSame(first.config.getStats(), restarted.config.getStats());
        assertEquals(0, restarted.config.getNumSearchScans().get());
        assertEquals(0, restarted.config.getNumRetrievalScans().get());
        assertEquals(0, restarted.config.getStats().getTotalResultsReturned());
        assertFalse(restarted.config.getQueryDataConsumerExecuting().get());
        assertFalse(restarted.config.getDocumentIdConsumerExecuting().get());
        assertNull(restarted.config.getCandidateQueue());
        assertNull(restarted.config.getResults());

        restarted.config.getDocumentIdConsumerExecuting().set(true);
        first.config.getDocumentIdConsumerExecuting().set(false);
        assertTrue(restarted.config.getDocumentIdConsumerExecuting().get(), "old consumer completion must not change the restarted execution");
        assertEquals(query.getQuery().getId().toString(), restarted.config.getQueryId());
    }

    @Test
    void schedulerDoesNotWriteRuntimeValuesIntoPrototypeSettings() {
        ShardQueryConfiguration query = queryConfig();
        DocumentScannerConfig settings = query.getDocumentScannerConfig();
        DocumentScheduler scheduler = new DocumentScheduler(query);
        assertNotSame(settings, scheduler.config);
        assertNull(settings.getQueryId());
        assertNull(settings.getAuthorizations());
        assertEquals(query.getAuthorizations(), scheduler.config.getAuthorizations());
    }

    @Test
    @Timeout(10)
    void oldWorkerCanFinishAfterRestartWithoutChangingNewExecution() throws Exception {
        ShardQueryConfiguration query = queryConfig();
        query.getDocumentScannerConfig().setCandidateQueuePollTimeMillis(10);
        query.getDocumentScannerConfig().setResultQueuePollTimeMillis(10);
        CountDownLatch oldStarted = new CountDownLatch(1);
        CountDownLatch releaseOld = new CountDownLatch(1);
        CountDownLatch oldFinished = new CountDownLatch(1);
        CountDownLatch newStarted = new CountDownLatch(1);
        CountDownLatch releaseNew = new CountDownLatch(1);
        ShardQueryConfiguration reset = new ShardQueryConfiguration(query);
        reset.setQuery(query.getQuery());
        reset.setQueriesIter(new Iterator<>() {
            private boolean consumed;

            @Override
            public boolean hasNext() {
                return !consumed;
            }

            @Override
            public QueryData next() {
                consumed = true;
                newStarted.countDown();
                await(releaseNew);
                return null;
            }
        });
        try (DocumentScheduler first = new DocumentScheduler(query); DocumentScheduler restarted = new DocumentScheduler(reset)) {
            first.iterator();
            first.config.getNumSearchScans().incrementAndGet();
            first.config.getSearchExecutorPool().execute(() -> {
                oldStarted.countDown();
                await(releaseOld);
                first.config.getNumSearchScans().decrementAndGet();
                first.config.getQueryDataConsumerExecuting().set(false);
                first.config.getStats().incrementTotalResultsReturned();
                oldFinished.countDown();
            });
            assertTrue(oldStarted.await(2, TimeUnit.SECONDS));
            first.close();
            restarted.iterator();
            assertTrue(newStarted.await(2, TimeUnit.SECONDS));
            assertTrue(restarted.config.getQueryDataConsumerExecuting().get());
            releaseOld.countDown();
            assertTrue(oldFinished.await(2, TimeUnit.SECONDS));
            assertTrue(restarted.config.getQueryDataConsumerExecuting().get());
            assertEquals(0, restarted.config.getNumSearchScans().get());
            assertEquals(0, restarted.config.getStats().getTotalResultsReturned());
            releaseNew.countDown();
            assertFalse(restarted.iterator().hasNext());
        } finally {
            releaseOld.countDown();
            releaseNew.countDown();
        }
    }

    private static void await(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException e) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private ShardQueryConfiguration queryConfig() {
        ShardQueryConfiguration config = new ShardQueryConfiguration();
        config.setDocumentScannerConfig(new DocumentScannerConfig());
        config.setAuthorizations(Set.of());
        config.setQueries(List.of());
        QueryImpl query = new QueryImpl();
        query.setId(UUID.randomUUID());
        config.setQuery(query);
        return config;
    }
}
