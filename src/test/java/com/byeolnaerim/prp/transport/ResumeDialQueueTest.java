package com.byeolnaerim.prp.transport;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ResumeDialQueueTest {
    @Test void probesOnceThenAdmitsThreeInOrderAndSkipsCancelledWaiters() throws Exception {
        try (var timer = new ScheduledThreadPoolExecutor(1)) {
            var queue = new ResumeDialQueue(timer);
            var starts = new LinkedBlockingQueue<ResumeDialQueue.Ticket>();
            var first = queue.schedule("origin", 0, starts::add);
            var cancelled = queue.schedule("origin", 0, starts::add);
            var next = queue.schedule("origin", 0, starts::add);
            var third = queue.schedule("origin", 0, starts::add);
            var fourth = queue.schedule("origin", 0, starts::add);
            var last = queue.schedule("origin", 0, starts::add);
            var other = queue.schedule("other", 0, starts::add);
            assertSame(first, starts.poll(2, TimeUnit.SECONDS));
            assertSame(other, starts.poll(2, TimeUnit.SECONDS));
            cancelled.cancel();
            other.finish(false);
            first.finish(false);
            assertSame(next, starts.poll(2, TimeUnit.SECONDS));
            assertSame(third, starts.poll(2, TimeUnit.SECONDS));
            assertSame(fourth, starts.poll(2, TimeUnit.SECONDS));
            timer.submit(() -> {}).get();
            assertTrue(starts.isEmpty());
            third.finish(false);
            assertSame(last, starts.poll(2, TimeUnit.SECONDS));
            next.finish(false);
            fourth.finish(false);
            last.finish(false);
        }
    }

    @Test void fastFailuresThrottleNewArrivalsEvenIfNobodyWasWaiting() throws Exception {
        try (var timer = new ScheduledThreadPoolExecutor(1)) {
            var queue = new ResumeDialQueue(timer);
            var starts = new LinkedBlockingQueue<ResumeDialQueue.Ticket>();
            queue.schedule("offline", 0, starts::add);
            var first = starts.poll(2, TimeUnit.SECONDS);
            long before = System.nanoTime();
            first.finish(true);
            var retry = queue.schedule("offline", 0, starts::add);
            var waiting = queue.schedule("offline", 0, starts::add);
            assertSame(retry, starts.poll(2, TimeUnit.SECONDS));
            assertTrue(System.nanoTime() - before >= TimeUnit.MILLISECONDS.toNanos(70));
            assertTrue(starts.isEmpty());
            retry.finish(false);
            assertSame(waiting, starts.poll(2, TimeUnit.SECONDS));
            waiting.finish(false);
        }
    }
}
