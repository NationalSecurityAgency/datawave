package datawave.ingest.table.aggregator;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class ScopedAggregatorOptionsTest {
    @Test
    void customHookReceivesOptionsWithoutMutatingSuppliedMap() {
        ConfigurableCombiner aggregator = new ConfigurableCombiner();
        Map<String,String> options = Map.of("setting", "custom");

        ScopedAggregatorOptions.configure(aggregator, options);

        assertEquals("custom", aggregator.setting);
        assertEquals(Map.of("setting", "custom"), options);
    }

    @Test
    void uidHookReceivesRemainingOptionsBeforeLimitIsAssigned() {
        RecordingUidAggregator aggregator = new RecordingUidAggregator();
        Map<String,String> options = Map.of("maxUids", "2", "setting", "custom");

        ScopedAggregatorOptions.configure(aggregator, options);

        assertEquals(Map.of("setting", "custom"), aggregator.received);
        assertEquals(GlobalIndexUidAggregator.MAX, aggregator.limitDuringConfigure);
        assertEquals(2, aggregator.maxUids);
        assertEquals(Map.of("maxUids", "2", "setting", "custom"), options);
    }

    @Test
    void unsupportedOptionsPreservePreviouslyConfiguredLimit() {
        GlobalIndexUidAggregator aggregator = new GlobalIndexUidAggregator();
        ScopedAggregatorOptions.configure(aggregator, Map.of("maxUids", "2"));
        Map<String,String> options = Map.of("maxUids", "0", "unsupported", "value");

        assertThrows(IllegalArgumentException.class, () -> ScopedAggregatorOptions.configure(aggregator, options));

        assertEquals(2, aggregator.maxUids);
        assertEquals(Map.of("maxUids", "0", "unsupported", "value"), options);
    }

    @ParameterizedTest
    @ValueSource(strings = {"-1", "invalid", "2147483648"})
    void invalidLimitsAreRejectedBeforeCallingHook(String limit) {
        RecordingUidAggregator aggregator = new RecordingUidAggregator();
        ScopedAggregatorOptions.configure(aggregator, Map.of("maxUids", "2", "setting", "initial"));
        aggregator.received = Map.of();

        assertThrows(IllegalArgumentException.class, () -> ScopedAggregatorOptions.configure(aggregator, Map.of("maxUids", limit, "setting", "replacement")));

        assertEquals(Map.of(), aggregator.received);
        assertEquals(2, aggregator.maxUids);
    }

    private static class ConfigurableCombiner extends PropogatingCombiner {
        private String setting;

        @Override
        public void configure(Map<String,String> options) {
            setting = options.remove("setting");
            super.configure(options);
        }
    }

    private static class RecordingUidAggregator extends GlobalIndexUidAggregator {
        private Map<String,String> received;
        private int limitDuringConfigure;

        @Override
        public void configure(Map<String,String> options) {
            received = new HashMap<>(options);
            limitDuringConfigure = maxUids;
            options.remove("setting");
            super.configure(options);
        }
    }
}
