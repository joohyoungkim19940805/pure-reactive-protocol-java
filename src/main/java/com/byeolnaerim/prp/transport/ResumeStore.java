package com.byeolnaerim.prp.transport;

/**
 * Atomic storage shared by trusted PRS1 acceptors. Keys are SHA-256 digests.
 * Synchronous calls run off the transport loop. Reject expired
 * revisions even if physical garbage collection has not run yet.
 */
public interface ResumeStore {
    record Snapshot(long revision, byte[] bytes) {}

    /** Return null for an unknown or expired key. Bound reads before allocating. */
    Snapshot load(String key, int maxBytes);

    /** Implementations with nonblocking drivers override this method. */
    default java.util.concurrent.CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
        return com.byeolnaerim.prp.internal.CheckpointIO.submit(() -> load(key, maxBytes));
    }

    /** Check a live revision without fetching the image when the backend supports it.
     * This is only a preflight. The subsequent write must still compare the revision. */
    default java.util.concurrent.CompletionStage<Boolean> ownsRevisionAsync(String key, long revision, int maxBytes) {
        return loadAsync(key, maxBytes).thenApply(s -> s != null && s.revision() == revision);
    }

    /** Opt-in append contract. Load returns the base plus all subsequent deltas in order.
     * A successful replacement discards the previous chain. Same fencing as compareAndSet. */
    interface Incremental extends ResumeStore {
        java.util.concurrent.CompletionStage<Boolean> appendAsync(
            String key, long revision, long expiresAtMillis, byte[] delta);
    }

    /** Compatibility entry points for synchronous callers only. */
    interface Reactive extends Incremental {
        @Override java.util.concurrent.CompletionStage<Snapshot> loadAsync(String key, int maxBytes);
        @Override java.util.concurrent.CompletionStage<Boolean> compareAndSetAsync(
            String key, long revision, long expiresAtMillis, byte[] bytes);

        @Override default Snapshot load(String key, int maxBytes) {
            return loadAsync(key, maxBytes).toCompletableFuture().join();
        }

        @Override default boolean compareAndSet(String key, long revision, long expiresAtMillis, byte[] bytes) {
            return compareAndSetAsync(key, revision, expiresAtMillis, bytes).toCompletableFuture().join();
        }
    }

    /**
     * Create with revision zero, otherwise update only a matching live revision.
     * Store revision + 1 on success. A null payload retires the key.
     */
    boolean compareAndSet(String key, long revision, long expiresAtMillis, byte[] bytes);

    /** Enqueue without blocking the caller. Complete only after durable commit or rejection.
     * The payload remains immutable through completion. */
    default java.util.concurrent.CompletionStage<Boolean> compareAndSetAsync(
            String key, long revision, long expiresAtMillis, byte[] bytes) {
        return com.byeolnaerim.prp.internal.CheckpointIO.submit(
            () -> compareAndSet(key, revision, expiresAtMillis, bytes));
    }
}
