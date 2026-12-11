package datawave.ingest.data.config.ingest;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import datawave.TestBaseIngestHelper;
import datawave.ingest.data.TypeRegistry;
import datawave.ingest.data.config.DataTypeHelper.Properties;

public class FieldNameAliaserNormalizerTest {

    private Configuration conf;

    @BeforeEach
    public void setup() {
        conf = new Configuration();
        conf.set(Properties.DATA_NAME, "test");
        conf.set("test" + TypeRegistry.INGEST_HELPER, TestBaseIngestHelper.class.getName());

        TypeRegistry.reset();
        TypeRegistry.getInstance(conf);

    }

    @Test
    public void testBadAliasConfig() throws Exception {
        conf.set("test.data.category.index.aliases.enabled", "true");
        conf.set("test.data.category.index.aliases", "totalnonsense");

        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();
        assertThrows(IllegalArgumentException.class, () -> fnan.setup(TypeRegistry.getType("test"), conf));
    }

    @Test
    public void testSetup() {
        conf.set("test.data.category.index.aliases.enabled", "true");
        conf.set("test.data.category.index.aliases", "FOO_1:BAR_1,BAR_2;FOO_2:BAR_3");
        conf.set("test.data.category.field.aliases", "HELLOWORLD:HELLO_WORLD");

        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();
        fnan.setup(TypeRegistry.getType("test"), conf);

        Map<String,String> expectedFieldAliases = new HashMap<>();
        expectedFieldAliases.put("HELLOWORLD", "HELLO_WORLD");

        assertEquals(expectedFieldAliases, fnan.getAliases());
        assertEquals(2, fnan.getIndexAliases("FOO_1").size());
        assertEquals(1, fnan.getIndexAliases("FOO_2").size());
    }

    @Test
    public void testNormalization() {

        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();
        fnan.setup(TypeRegistry.getType("test"), conf);

        String testFieldName = "HeLLo_wOrLd";
        String normalizedFieldName = fnan.normalizeAndAlias(testFieldName);

        assertEquals("HELLO_WORLD", normalizedFieldName);

        testFieldName = "Bar_3";

        normalizedFieldName = fnan.normalizeAndAlias(testFieldName);

        assertEquals("BAR_3", normalizedFieldName);
    }

    @Test
    public void testCanonicalNameReturnsSameInstance() {
        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();
        fnan.setup(TypeRegistry.getType("test"), conf);

        for (String name : new String[] {"HELLO_WORLD", "FIELD.GROUP_0", "ABC123", "_", ""}) {
            assertSame(name, fnan.canonicalizeFieldName(name, FieldNameAliaserNormalizer.FIELD.NAME), name);
            assertSame(name, fnan.normalizeAndAlias(name), name);
        }
    }

    @Test
    public void testNonCanonicalCharacters() {
        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();
        fnan.setup(TypeRegistry.getType("test"), conf);

        // first offending character at the start, middle and end of the name
        assertEquals("HELLO_WORLD", fnan.normalizeAndAlias("hello-world"));
        assertEquals("HELLO_WORLD", fnan.normalizeAndAlias("HELLO-world"));
        assertEquals("HELLO_WORLD_", fnan.normalizeAndAlias("HELLO_WORLD$"));
        assertEquals("_TIMESTAMP", fnan.normalizeAndAlias("@timestamp"));
        assertEquals("CAF_", fnan.normalizeAndAlias("CAF\u00C9"));
        assertEquals("A_B", fnan.normalizeAndAlias("A B"));
        assertNull(fnan.canonicalizeFieldName(null, FieldNameAliaserNormalizer.FIELD.NAME));
    }

    @Test
    public void testWildcardHandlingByType() {
        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();

        assertEquals("FOO_", fnan.canonicalizeFieldName("FOO*", FieldNameAliaserNormalizer.FIELD.NAME));
        assertEquals("FOO(.*)", fnan.canonicalizeFieldName("FOO*", FieldNameAliaserNormalizer.FIELD.PATTERN));
        assertEquals("FOO(.*)", fnan.canonicalizeFieldName("foo*", FieldNameAliaserNormalizer.FIELD.PATTERN));
        assertEquals("BAR_*", fnan.canonicalizeFieldName("BAR_*", FieldNameAliaserNormalizer.FIELD.PATTERN_ALIAS));
        assertEquals("BAR_*", fnan.canonicalizeFieldName("bar_*", FieldNameAliaserNormalizer.FIELD.PATTERN_ALIAS));
    }

    @Test
    public void testPatternAlias() {
        conf.set("test.data.category.field.aliases", "FOO*:BAR_*,EXACT:RENAMED");

        FieldNameAliaserNormalizer fnan = new FieldNameAliaserNormalizer();
        fnan.setup(TypeRegistry.getType("test"), conf);

        assertEquals("BAR_XYZ", fnan.normalizeAndAlias("FOOXYZ"));
        assertEquals("BAR_XYZ", fnan.normalizeAndAlias("fooxyz"));
        assertEquals("RENAMED", fnan.normalizeAndAlias("EXACT"));
        assertEquals("RENAMED", fnan.normalizeAndAlias("exact"));
    }

}
