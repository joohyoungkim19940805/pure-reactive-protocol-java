/*
 * Copyright 2026 PRP contributors.
 * Added 2026-12-17 for the PRP build of Kwik.
 * SPDX-License-Identifier: LGPL-3.0-or-later
 */
package tech.kwik.core.concurrent;

import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Each owner stays on one serial timer queue. Releasing a connection cancels its
 * own futures only. No connection can stop a queue used by another connection.
 */
public final class ConnectionTimers {
    private static final AtomicInteger NEXT = new AtomicInteger();
    private static final ScheduledThreadPoolExecutor[] QUEUES =
            new ScheduledThreadPoolExecutor[Math.max(2, Math.min(16, Runtime.getRuntime().availableProcessors()))];

    static {
        var factory = Thread.ofPlatform().daemon(true).inheritInheritableThreadLocals(false)
                .name("kwik-timer-", 0).factory();
        for (int i = 0; i < QUEUES.length; i++) {
            var executor = new ScheduledThreadPoolExecutor(1, factory);
            executor.setRemoveOnCancelPolicy(true);
            QUEUES[i] = executor;
        }
    }

    private final ScheduledThreadPoolExecutor queue = QUEUES[Math.floorMod(NEXT.getAndIncrement(), QUEUES.length)];

    public ScheduledFuture<?> schedule(Runnable command, long delay, TimeUnit unit) {
        return queue.schedule(command, delay, unit);
    }

    public ScheduledFuture<?> scheduleAtFixedRate(Runnable command, long delay, long period, TimeUnit unit) {
        return queue.scheduleAtFixedRate(command, delay, period, unit);
    }
}
