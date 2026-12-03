package datawave.core.iterators;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Constructor;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import org.apache.accumulo.core.iterators.IteratorEnvironment;
import org.junit.jupiter.api.Test;

class IteratorThreadPoolManagerTest {

    // name format of threads created by Executors.defaultThreadFactory(), used by the manager's scheduled watchers
    private static final Pattern DEFAULT_POOL_THREAD = Pattern.compile("pool-(\\d+)-thread-\\d+");

    @Test
    void eachWatcherUsesOneThread() throws Exception {
        Set<Long> existing = Thread.getAllStackTraces().keySet().stream().map(Thread::getId).collect(Collectors.toSet());

        // build a new manager rather than the shared singleton, so its watchers are known to start in this test
        Constructor<IteratorThreadPoolManager> constructor = IteratorThreadPoolManager.class.getDeclaredConstructor(IteratorEnvironment.class);
        constructor.setAccessible(true);
        constructor.newInstance((IteratorEnvironment) null);

        // The watchers first run after 1 second. A scheduled pool with a core size above 1 starts another
        // thread each time its periodic task is re-queued, so a second thread would show up by now.
        TimeUnit.SECONDS.sleep(3);

        Map<String,Integer> threadsPerPool = new TreeMap<>();
        for (Thread thread : Thread.getAllStackTraces().keySet()) {
            Matcher matcher = DEFAULT_POOL_THREAD.matcher(thread.getName());
            if (!existing.contains(thread.getId()) && matcher.matches()) {
                threadsPerPool.merge("pool-" + matcher.group(1), 1, Integer::sum);
            }
        }

        // one for each pool size watcher, plus the ivarator timeout watcher and the ivarator monitor
        assertTrue(threadsPerPool.size() >= 4, "expected the manager's watcher threads, found " + threadsPerPool);
        threadsPerPool.forEach((pool, count) -> assertEquals(1, count, pool + " should use a single thread, found " + threadsPerPool));
    }
}
