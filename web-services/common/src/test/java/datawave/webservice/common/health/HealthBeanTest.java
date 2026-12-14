package datawave.webservice.common.health;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;

import javax.servlet.http.HttpServletRequest;
import javax.ws.rs.core.Response;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import datawave.core.common.cache.AccumuloTableCache;
import datawave.core.common.connection.AccumuloConnectionFactory;
import datawave.webservice.result.GenericResponse;

@ExtendWith(MockitoExtension.class)
public class HealthBeanTest {

    @Mock
    private AccumuloTableCache tableCache;

    @Mock
    private AccumuloConnectionFactory connectionFactory;

    @Mock
    private HttpServletRequest request;

    @InjectMocks
    private HealthBean healthBean;

    @BeforeEach
    public void setUp() throws Exception {
        Field maxUsedPercent = HealthBean.class.getDeclaredField("maxUsedPercent");
        maxUsedPercent.setAccessible(true);
        maxUsedPercent.setInt(healthBean, 200);
        Field state = HealthBean.class.getDeclaredField("state");
        state.setAccessible(true);
        assertEquals("HEALTHY", ((Enum<?>) state.get(null)).name());
        when(request.getRemoteAddr()).thenReturn("127.0.0.1");
    }

    @AfterEach
    public void tearDown() {
        healthBean.updateStatus("ready", request).close();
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
        when(tableCache.isAvailable()).thenReturn(false, true);
        when(connectionFactory.getConnectionUsagePercent()).thenReturn(0);

        Response response = healthBean.health();
        HealthBean.ServerHealth health = (HealthBean.ServerHealth) response.getEntity();

        assertEquals(503, response.getStatus());
        assertEquals("drain", health.getStatus());
        assertEquals("Accumulo table cache is not ready yet", health.getDetails());
        try (Response recovered = healthBean.health()) {
            assertEquals(200, recovered.getStatus());
            assertEquals("ready", ((HealthBean.ServerHealth) recovered.getEntity()).getStatus());
        }
    }

    @Test
    public void testConnectionsExhausted() {
        when(tableCache.isAvailable()).thenReturn(true);
        when(connectionFactory.getConnectionUsagePercent()).thenReturn(200, 199);

        Response response = healthBean.health();
        HealthBean.ServerHealth health = (HealthBean.ServerHealth) response.getEntity();

        assertEquals(503, response.getStatus());
        assertEquals("drain", health.getStatus());
        try (Response recovered = healthBean.health()) {
            assertEquals(200, recovered.getStatus());
            assertEquals("ready", ((HealthBean.ServerHealth) recovered.getEntity()).getStatus());
        }
    }

    @ParameterizedTest
    @CsvSource({"READY, ready", "' Healthy ', ready", "' DrAiN ', drain"})
    public void testStatusUpdate(String status, String expectedStatus) {
        try (Response response = healthBean.updateStatus("drain", request)) {
            assertEquals(200, response.getStatus());
            assertEquals("ready", ((GenericResponse<?>) response.getEntity()).getResult());
        }
        try (Response response = healthBean.updateStatus(status, request)) {
            assertEquals(200, response.getStatus());
            assertEquals("drain", ((GenericResponse<?>) response.getEntity()).getResult());
        }
        when(tableCache.isAvailable()).thenReturn(true);
        try (Response response = healthBean.health()) {
            assertEquals(200, response.getStatus());
            assertEquals(expectedStatus, ((HealthBean.ServerHealth) response.getEntity()).getStatus());
        }
    }

    @ParameterizedTest
    @NullAndEmptySource
    @ValueSource(strings = {" ", "maintenance"})
    public void testInvalidStatusDoesNotChangeState(String status) {
        healthBean.updateStatus("drain", request).close();
        try (Response response = healthBean.updateStatus(status, request)) {
            assertEquals(400, response.getStatus());
            assertEquals("Status must be one of: drain, healthy, ready", ((GenericResponse<?>) response.getEntity()).getResult());
        }
        when(tableCache.isAvailable()).thenReturn(true);
        try (Response response = healthBean.health()) {
            assertEquals(200, response.getStatus());
            assertEquals("drain", ((HealthBean.ServerHealth) response.getEntity()).getStatus());
        }
    }
}
