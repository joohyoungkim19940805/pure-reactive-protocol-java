package com.byeolnaerim.prp.internal;

import java.util.concurrent.*;
import java.util.function.Supplier;

/** Bounded isolation for stores which only have synchronous operations. */
public final class CheckpointIO {
    private static final ThreadPoolExecutor WORKERS = new ThreadPoolExecutor(16, 16, 30, TimeUnit.SECONDS,
        new ArrayBlockingQueue<>(8192), Thread.ofPlatform().daemon(true).name("prp-storage-", 0)
            .inheritInheritableThreadLocals(false).factory());
    static { WORKERS.allowCoreThreadTimeOut(true); }
    private CheckpointIO() {}

    public static <T> CompletionStage<T> submit(Supplier<T> task) {
        try {
            return CompletableFuture.supplyAsync(task, WORKERS);
        } catch (RejectedExecutionException full) {
            return CompletableFuture.failedFuture(full);
        }
    }
}
