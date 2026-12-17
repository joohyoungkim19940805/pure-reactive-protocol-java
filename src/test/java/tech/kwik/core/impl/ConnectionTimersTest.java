package tech.kwik.core.impl;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

import java.util.ArrayList;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import tech.kwik.core.concurrent.ConnectionTimers;
import tech.kwik.core.log.NullLogger;

class ConnectionTimersTest {
    @Test void thousandsOfOwnersShareBoundedSerialQueues() throws Exception {
        Set<Thread> workers = ConcurrentHashMap.newKeySet();
        var tasks = new ArrayList<java.util.concurrent.ScheduledFuture<?>>();
        for (int i = 0; i < 3000; i++) {
            var timers = new ConnectionTimers();
            var cancelled = timers.schedule(() -> fail("Cancelled timer fired"), 1, TimeUnit.DAYS);
            assertTrue(cancelled.cancel(false));
            tasks.add(timers.schedule(() -> workers.add(Thread.currentThread()), 0, TimeUnit.MILLISECONDS));
        }
        for (var task : tasks) task.get(5, TimeUnit.SECONDS);
        assertFalse(workers.isEmpty());
        assertTrue(workers.size() <= 16);
        var owner = new ConnectionTimers();
        var ordered = new ArrayList<Integer>();
        for (int i = 0; i < 100; i++) {
            int next = i;
            owner.schedule(() -> ordered.add(next), 0, TimeUnit.MILLISECONDS);
        }
        owner.schedule(() -> {}, 0, TimeUnit.MILLISECONDS).get(5, TimeUnit.SECONDS);
        assertEquals(java.util.stream.IntStream.range(0, 100).boxed().toList(), ordered);
    }

    @Test void closingOneIdleTimerCannotDisableTheOthers() throws Exception {
        var stopped = mock(QuicConnectionImpl.class);
        var timer = new IdleTimer(stopped, new NullLogger(), 10);
        timer.setIdleTimeout(60_000);
        timer.shutdown();
        timer.setIdleTimeout(1);
        assertFalse(timer.isEnabled());
        var live = mock(QuicConnectionImpl.class);
        var expired = new CountDownLatch(32);
        doAnswer(invocation -> { expired.countDown(); return null; }).when(live).silentlyCloseConnection(anyLong());
        for (int i = 0; i < 32; i++) {
            new IdleTimer(live, new NullLogger(), 10).setIdleTimeout(1);
        }
        assertTrue(expired.await(5, TimeUnit.SECONDS));
        verify(live, times(32)).silentlyCloseConnection(1L);
        verifyNoInteractions(stopped);
    }
}
