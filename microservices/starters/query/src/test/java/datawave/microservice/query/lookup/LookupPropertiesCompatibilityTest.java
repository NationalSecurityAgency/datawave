package datawave.microservice.query.lookup;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import java.util.HashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import datawave.microservice.query.translateid.TranslateIdProperties;

@SuppressWarnings("deprecation")
public class LookupPropertiesCompatibilityTest {

    @Test
    public void legacyLookupConfigurationBindsToRenamedProperties() {
        LookupProperties properties = bindLookup("types", "batch-lookup-limit");

        assertEquals(25, properties.getBatchLookupUpperLimit());
        assertEquals("EVENT_ID", properties.getUuidTypes().get("EVENT_ID").getFieldName());
        assertSame(properties.getUuidTypes(), properties.getTypes());
    }

    @Test
    public void renamedLookupConfigurationRemainsAccessibleToLegacyCallers() {
        LookupProperties properties = bindLookup("uuid-types", "batch-lookup-upper-limit");

        assertEquals(25, properties.getBatchLookupLimit());
        assertEquals("EVENT_ID", properties.getTypes().get("EVENT_ID").getFieldName());
    }

    @Test
    public void legacyTranslateIdConfigurationBindsAndFiltersUuidTypes() {
        TranslateIdProperties properties = bindTranslateId("types");

        assertEquals(1, properties.getUuidTypes().size());
        assertEquals("EVENT_ID", properties.getUuidTypes().get("EVENT_ID").getFieldName());
        assertSame(properties.getUuidTypes(), properties.getTypes());
    }

    @Test
    public void renamedTranslateIdConfigurationRemainsAccessibleToLegacyCallers() {
        TranslateIdProperties properties = bindTranslateId("uuid-types");

        assertEquals(1, properties.getTypes().size());
        assertEquals("EVENT_ID", properties.getTypes().get("EVENT_ID").getFieldName());
    }

    private LookupProperties bindLookup(String typesProperty, String limitProperty) {
        Map<String,Object> configuration = new HashMap<>();
        configuration.put("datawave.query.lookup." + typesProperty + ".[EVENT_ID].field-name", "EVENT_ID");
        configuration.put("datawave.query.lookup." + limitProperty, "25");
        return new Binder(new MapConfigurationPropertySource(configuration)).bind("datawave.query.lookup", Bindable.of(LookupProperties.class)).get();
    }

    private TranslateIdProperties bindTranslateId(String typesProperty) {
        Map<String,Object> configuration = new HashMap<>();
        String prefix = "datawave.query.translateid." + typesProperty;
        configuration.put(prefix + ".[EVENT_ID].field-name", "EVENT_ID");
        configuration.put(prefix + ".[EVENT_ID].query-logics.default", "LuceneUUIDEventQuery");
        configuration.put(prefix + ".[OTHER_ID].field-name", "OTHER_ID");
        configuration.put(prefix + ".[OTHER_ID].query-logics.default", "OtherQuery");
        return new Binder(new MapConfigurationPropertySource(configuration)).bind("datawave.query.translateid", Bindable.of(TranslateIdProperties.class)).get();
    }
}
