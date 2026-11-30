package datawave.webservice.common.health;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;

import javax.ws.rs.core.Response;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import datawave.core.common.cache.AccumuloTableCache;
import datawave.core.common.connection.AccumuloConnectionFactory;

@ExtendWith(MockitoExtension.class)
public class HealthBeanTest {

    @Mock
    private AccumuloTableCache tableCache;

    @Mock
    private AccumuloConnectionFactory connectionFactory;

    @InjectMocks
    private HealthBean healthBean;

    @BeforeEach
    public void setUp() throws Exception {
        Field maxUsedPercent = HealthBean.class.getDeclaredField("maxUsedPercent");
        maxUsedPercent.setAccessible(true);
        maxUsedPercent.setInt(healthBean, 200);
    }

    @Test
    public void testHealthy() {
        when(tableCache.isAvailable()).thenReturn(true);
        when(connectionFactory.getConnectionUsagePercent()).thenReturn(10);

        Response response = healthBean.health();
        HealthBean.ServerHealth health = (HealthBean.ServerHealth) response.getEntity();

        assertEquals(200, response.getStatus());
        assertEquals("ready", health.getStatus());
        assertEquals("System healthy", health.getDetails());
    }

    @Test
    public void testTableCacheNotReady() {
        when(tableCache.isAvailable()).thenReturn(false);
        when(connectionFactory.getConnectionUsagePercent()).thenReturn(0);

        Response response = healthBean.health();
        HealthBean.ServerHealth health = (HealthBean.ServerHealth) response.getEntity();

        assertEquals(503, response.getStatus());
        assertEquals("drain", health.getStatus());
        assertEquals("Accumulo table cache is not ready yet", health.getDetails());
    }

    @Test
    public void testConnectionsExhausted() {
        when(tableCache.isAvailable()).thenReturn(true);
        when(connectionFactory.getConnectionUsagePercent()).thenReturn(200);

        Response response = healthBean.health();
        HealthBean.ServerHealth health = (HealthBean.ServerHealth) response.getEntity();

        assertEquals(503, response.getStatus());
        assertEquals("drain", health.getStatus());
    }
}
