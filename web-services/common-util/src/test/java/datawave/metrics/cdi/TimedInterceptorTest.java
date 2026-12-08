package datawave.metrics.cdi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import org.junit.jupiter.api.Test;

import com.codahale.metrics.annotation.Timed;

import jakarta.interceptor.InvocationContext;

public class TimedInterceptorTest {

    static class TimedMethods {
        @Timed(name = "dw.test.absolute", absolute = true)
        public void absolute() {}

        @Timed(name = "relative")
        public void relative() {}

        @Timed
        public void unnamed() {}
    }

    @Timed
    static class TimedClass {
        public void anyMethod() {}
    }

    @Test
    public void testTimerNames() throws Exception {
        assertEquals("dw.test.absolute", TimedInterceptor.timerName(TimedMethods.class.getMethod("absolute")));
        assertEquals(TimedMethods.class.getName() + ".relative", TimedInterceptor.timerName(TimedMethods.class.getMethod("relative")));
        assertEquals(TimedMethods.class.getName() + ".unnamed", TimedInterceptor.timerName(TimedMethods.class.getMethod("unnamed")));
        assertEquals(TimedClass.class.getName() + ".anyMethod", TimedInterceptor.timerName(TimedClass.class.getMethod("anyMethod")));
    }

    @Test
    public void testInvocationIsTimedInSharedRegistry() throws Exception {
        long before = DatawaveMetricRegistry.get().timer("dw.test.absolute").getCount();

        InvocationContext ctx = mock(InvocationContext.class);

        when(ctx.getMethod()).thenReturn(TimedMethods.class.getMethod("absolute"));
        when(ctx.proceed()).thenReturn("result");

        assertEquals("result", new TimedInterceptor().time(ctx));
        verify(ctx);
        assertEquals(before + 1, DatawaveMetricRegistry.get().timer("dw.test.absolute").getCount());
    }
}
