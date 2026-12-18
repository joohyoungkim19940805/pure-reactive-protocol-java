package com.byeolnaerim.prp.transport;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.IntPredicate;

/** Groups only overlapping updates. Creation and retirement have their own CAS paths. */
final class CheckpointWrites {
    record Update(String key, long revision, long expires, byte[] bytes, boolean append,
                  CompletableFuture<Boolean> result) {}

    private final int concurrency, slowConcurrency, groupSize;
    private long slowUntil = System.nanoTime();
    private final Function<List<Update>, CompletionStage<IntPredicate>> send;
    private final ArrayDeque<Update> pending = new ArrayDeque<>();
    private int active;
    private long queuedBytes;

    CheckpointWrites(int concurrency, int slowConcurrency, int groupSize,
                     Function<List<Update>, CompletionStage<IntPredicate>> send) {
        this.concurrency = concurrency;
        this.slowConcurrency = slowConcurrency;
        this.groupSize = groupSize;
        this.send = send;
    }

    CompletionStage<Boolean> submit(String key, long revision, long expires, byte[] bytes, boolean append) {
        if (revision == Long.MAX_VALUE)
            return CompletableFuture.failedFuture(new ArithmeticException("PRS1 revision exhausted"));
        var update = new Update(key, revision, expires, bytes, append, new CompletableFuture<>());
        synchronized (pending) {
            if (pending.size() >= 8192 || queuedBytes + bytes.length > (64L << 20))
                return CompletableFuture.failedFuture(new RejectedExecutionException("PRS1 checkpoint queue full"));
            pending.addLast(update);
            queuedBytes += bytes.length;
            if (active >= parallelism()) return update.result;
            active++;
        }
        drain();
        return update.result;
    }

    private int parallelism() {
        return System.nanoTime() - slowUntil < 0 ? slowConcurrency : concurrency;
    }

    private void drain() {
        List<Update> batch;
        synchronized (pending) {
            if (pending.isEmpty()) {
                active--;
                return;
            }
            if (pending.size() == 1) {
                var update = pending.removeFirst();
                queuedBytes -= update.bytes.length;
                batch = List.of(update);
            } else batch = takeBatch();
        }
        long start = System.nanoTime();
        CompletionStage<IntPredicate> result;
        try {
            result = send.apply(batch);
        } catch (RuntimeException failure) {
            result = CompletableFuture.failedFuture(failure);
        }
        result.whenComplete((matches, error) -> {
            // Back off a shared WAL bottleneck, or overlap independent document
            // updates after a journal stall, according to the store's limits.
            boolean more;
            synchronized (pending) {
                if (System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(50))
                    slowUntil = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
                more = !pending.isEmpty() && active <= parallelism();
                if (!more) active--;
            }
            if (more) CompletableFuture.runAsync(this::drain);
            if (batch.size() == 1) finish(batch, matches, error);
            else CompletableFuture.runAsync(() -> finish(batch, matches, error));
        });
    }

    private static void finish(List<Update> batch, IntPredicate matches, Throwable error) {
        for (int i = 0; i < batch.size(); i++) {
            var future = batch.get(i).result;
            if (error != null) future.completeExceptionally(error);
            else {
                try { future.complete(matches.test(i)); }
                catch (RuntimeException failure) { future.completeExceptionally(failure); }
            }
        }
    }

    private List<Update> takeBatch() {
        int count = Math.min(groupSize, pending.size());
        var batch = new ArrayList<Update>(count);
        var keys = new HashSet<String>();
        int bytes = 0;
        // UPDATE FROM requires a unique source row per target. Keep competing
        // owners in separate atomic operations even if their payloads coincide.
        while (batch.size() < count) {
            var next = pending.getFirst();
            if (!batch.isEmpty() && bytes + next.bytes.length > (4 << 20)) break;
            if (!keys.add(next.key)) break;
            batch.add(pending.removeFirst());
            bytes += next.bytes.length;
        }
        queuedBytes -= bytes;
        return batch;
    }
}
