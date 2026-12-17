package tech.kwik.core.concurrent;

import java.util.Set;
import java.util.concurrent.*;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ConnectionLoopTest {
    @Test void thousandsOfConnectionsShareBoundedWorkersAndKeepOrder() throws Exception {
        Set<Thread> threads = ConcurrentHashMap.newKeySet();
        var done = new CountDownLatch(3000);
        for (int i = 0; i < 3000; i++) {
            var loop = new ConnectionLoop();
            var first = new CompletableFuture<Thread>();
            loop.execute(() -> first.complete(Thread.currentThread()));
            loop.execute(() -> {
                if (Thread.currentThread() == first.getNow(null)) {
                    threads.add(Thread.currentThread());
                    done.countDown();
                }
            });
        }
        assertTrue(done.await(5, TimeUnit.SECONDS));
        assertTrue(threads.size() <= 16);
        assertTrue(threads.stream().noneMatch(Thread::isVirtual));
    }

    @Test void blockingCallbacksSerializeOnlyWithinTheirConnection() throws Exception {
        var release = new CompletableFuture<Void>();
        try (var a = new ConnectionLoop.Callbacks(); var b = new ConnectionLoop.Callbacks()) {
            a.execute(release::join);
            var second = a.submit(() -> 2);
            try {
                assertEquals(3, b.submit(() -> 3).get(2, TimeUnit.SECONDS));
                assertFalse(second.isDone());
            } finally {
                release.complete(null);
            }
            assertEquals(2, second.get(2, TimeUnit.SECONDS));
        }
    }
}
