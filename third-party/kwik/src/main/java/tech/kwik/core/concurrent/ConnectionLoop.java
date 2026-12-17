/*
 * Copyright 2026 PRP contributors.
 * Added 2026-12-17 for the PRP build of Kwik.
 * SPDX-License-Identifier: LGPL-3.0-or-later
 */
package tech.kwik.core.concurrent;

import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** Shared QUIC workers. An owner always submits to the same serial queue. */
public final class ConnectionLoop implements Executor {
    private static final AtomicInteger NEXT = new AtomicInteger();
    private static final ScheduledThreadPoolExecutor[] LOOPS =
            new ScheduledThreadPoolExecutor[Math.max(2, Math.min(16, Runtime.getRuntime().availableProcessors()))];

    static {
        var factory = Thread.ofPlatform().name("kwik-io-", 0).daemon(true)
                .inheritInheritableThreadLocals(false).factory();
        for (int i = 0; i < LOOPS.length; i++) {
            LOOPS[i] = new ScheduledThreadPoolExecutor(1, factory);
            LOOPS[i].setRemoveOnCancelPolicy(true);
        }
    }

    private final ScheduledThreadPoolExecutor loop = LOOPS[Math.floorMod(NEXT.getAndIncrement(), LOOPS.length)];

    @Override public void execute(Runnable event) { loop.execute(event); }

    public ScheduledFuture<?> schedule(Runnable event, long millis) {
        return loop.schedule(event, millis, TimeUnit.MILLISECONDS);
    }

    /** User callbacks can block. Run only active drains off the I/O workers, in submission order. */
    public static final class Callbacks extends AbstractExecutorService {
        private static final Executor DISPATCH = Executors.newThreadPerTaskExecutor(
                Thread.ofVirtual().name("kwik-callback-", 0).inheritInheritableThreadLocals(false).factory());
        private final ArrayDeque<Runnable> work = new ArrayDeque<>();
        private boolean active, closed;

        @Override public synchronized void execute(Runnable task) {
            if (closed) {
                if (task instanceof Future<?> future) future.cancel(false);
                return;
            }
            work.addLast(task);
            if (!active) {
                active = true;
                DISPATCH.execute(this::drain);
            }
        }

        private void drain() {
            try {
                while (true) {
                    Runnable task;
                    synchronized (this) { task = work.pollFirst(); }
                    if (task == null) return;
                    task.run();
                }
            } finally {
                synchronized (this) {
                    if (work.isEmpty()) {
                        active = false;
                        notifyAll();
                    } else DISPATCH.execute(this::drain);
                }
            }
        }

        @Override public synchronized void shutdown() { closed = true; notifyAll(); }

        @Override public synchronized List<Runnable> shutdownNow() {
            shutdown();
            var remaining = List.copyOf(work);
            work.clear();
            return remaining;
        }

        @Override public synchronized boolean isShutdown() { return closed; }
        @Override public synchronized boolean isTerminated() { return closed && !active; }
        @Override public synchronized boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
            long start = System.nanoTime(), left = unit.toNanos(timeout);
            while (!isTerminated() && left > 0) {
                TimeUnit.NANOSECONDS.timedWait(this, left);
                left = unit.toNanos(timeout) - (System.nanoTime() - start);
            }
            return isTerminated();
        }
    }
}
