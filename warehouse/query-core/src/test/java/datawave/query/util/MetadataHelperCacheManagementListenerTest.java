package datawave.query.util;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.verify;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.Predicate;

import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.shared.SharedCountListener;
import org.apache.curator.framework.recipes.shared.SharedCountReader;
import org.apache.curator.framework.state.ConnectionState;
import org.apache.curator.test.TestingServer;
import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.LoggerContext;
import org.apache.logging.log4j.core.appender.AbstractAppender;
import org.apache.logging.log4j.core.config.Configuration;
import org.apache.logging.log4j.core.config.LoggerConfig;
import org.apache.logging.log4j.core.config.Property;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.core.common.cache.SharedCacheCoordinator;

/**
 * Exercises {@link MetadataHelperCacheManagementListener} against an in-memory ZooKeeper and verifies both its cache eviction behavior and its log output.
 */
public class MetadataHelperCacheManagementListenerTest {

    private static final String TABLE = "metadata";
    private static final String LOGGER_NAME = MetadataHelperCacheManagementListener.class.getName();
    private static final long WAIT_MS = 10_000L;

    private TestingServer zookeeper;
    private MetadataCacheManager cacheManager;
    private MetadataHelperCacheManagementListener listener;
    private SharedCacheCoordinator otherServer;
    private CapturingAppender appender;

    @BeforeEach
    public void setUp() throws Exception {
        appender = CapturingAppender.attach(LOGGER_NAME);
        zookeeper = new TestingServer(true);
        cacheManager = mock(MetadataCacheManager.class);
        listener = new MetadataHelperCacheManagementListener(zookeeper.getConnectString(), cacheManager, new String[] {TABLE});
    }

    @AfterEach
    public void tearDown() throws Exception {
        if (otherServer != null) {
            otherServer.stop();
        }
        if (listener != null) {
            shutdown(listener);
        }
        zookeeper.close();
        appender.detach();
    }

    @Test
    public void logsListenerCreation() {
        assertLogged(Level.DEBUG, m -> m.equals("created CacheManagement listener for table: " + TABLE));
    }

    @Test
    public void evictsCachesWhenAnotherServerIncrementsCounter() throws Exception {
        otherServer = new SharedCacheCoordinator(TABLE, zookeeper.getConnectString(), 30, 300, 10);
        otherServer.start();
        otherServer.registerCounter(TABLE, noOpListener());
        otherServer.incrementCounter(TABLE);

        verify(cacheManager, timeout(WAIT_MS)).evictCaches();
        assertLogged(Level.TRACE, m -> m.startsWith("countHasChanged from ") && m.endsWith(" to 2 for " + TABLE));
        assertLogged(Level.DEBUG, m -> m.equals("will evictCaches for " + TABLE));
    }

    @Test
    public void doesNotEvictCachesWhenCountIsUnchanged() throws Exception {
        // Deliver a notification carrying the count this server already holds, as happens for a change this server made itself.
        // Calling the registered listener directly avoids racing the asynchronous ZooKeeper notification.
        SharedCacheCoordinator coordinator = coordinator(listener);
        SharedCountListener countListener = registeredListener(coordinator);
        countListener.countHasChanged(null, 1);

        verify(cacheManager, never()).evictCaches();
        assertLogged(Level.TRACE, m -> m.equals("countHasChanged from null to 1 for " + TABLE));
        assertLogged(Level.TRACE, m -> m.equals("did not evictCaches for " + TABLE));
    }

    @Test
    public void logsConnectionStateChanges() throws Exception {
        zookeeper.restart();
        assertLogged(Level.TRACE, m -> m.startsWith("stateChanged(") && m.contains("RECONNECTED"));
    }

    private void assertLogged(Level level, Predicate<String> matcher) {
        long deadline = System.currentTimeMillis() + WAIT_MS;
        while (System.currentTimeMillis() < deadline) {
            if (appender.events.stream().anyMatch(e -> e.level == level && matcher.test(e.message))) {
                return;
            }
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        fail("Expected " + level + " message not logged. Captured: " + appender.events);
    }

    private static SharedCountListener noOpListener() {
        return new SharedCountListener() {
            @Override
            public void countHasChanged(SharedCountReader sharedCount, int newCount) {}

            @Override
            public void stateChanged(CuratorFramework client, ConnectionState newState) {}
        };
    }

    @SuppressWarnings("unchecked")
    private static SharedCacheCoordinator coordinator(MetadataHelperCacheManagementListener listener) throws Exception {
        List<SharedCacheCoordinator> coordinators = (List<SharedCacheCoordinator>) getField(listener, "cacheCoordinators");
        assertEquals(1, coordinators.size(), "expected one coordinator");
        return coordinators.get(0);
    }

    @SuppressWarnings("unchecked")
    private static SharedCountListener registeredListener(SharedCacheCoordinator coordinator) throws Exception {
        Map<String,SharedCountListener> listeners = (Map<String,SharedCountListener>) getField(coordinator, "sharedCountListeners");
        return listeners.get(TABLE);
    }

    private static void shutdown(MetadataHelperCacheManagementListener listener) throws Exception {
        Method shutdown = MetadataHelperCacheManagementListener.class.getDeclaredMethod("shutdown");
        shutdown.setAccessible(true);
        shutdown.invoke(listener);
    }

    private static Object getField(Object target, String name) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    /**
     * Captures events for a single logger at TRACE and above, copying level and formatted message at append time.
     */
    private static class CapturingAppender extends AbstractAppender {
        private final List<Captured> events = new CopyOnWriteArrayList<>();
        private String loggerName;

        private CapturingAppender() {
            super("capture-" + System.nanoTime(), null, null, true, Property.EMPTY_ARRAY);
        }

        static CapturingAppender attach(String loggerName) {
            CapturingAppender appender = new CapturingAppender();
            appender.loggerName = loggerName;
            appender.start();

            LoggerContext ctx = LoggerContext.getContext(false);
            Configuration config = ctx.getConfiguration();
            LoggerConfig loggerConfig = new LoggerConfig(loggerName, Level.TRACE, true);
            loggerConfig.addAppender(appender, Level.TRACE, null);
            config.addLogger(loggerName, loggerConfig);
            ctx.updateLoggers();
            return appender;
        }

        void detach() {
            LoggerContext ctx = LoggerContext.getContext(false);
            ctx.getConfiguration().removeLogger(loggerName);
            ctx.updateLoggers();
            stop();
        }

        @Override
        public void append(LogEvent event) {
            events.add(new Captured(event.getLevel(), event.getMessage().getFormattedMessage()));
        }
    }

    private static class Captured {
        final Level level;
        final String message;

        Captured(Level level, String message) {
            this.level = level;
            this.message = message;
        }

        @Override
        public String toString() {
            return level + " " + message;
        }
    }
}
