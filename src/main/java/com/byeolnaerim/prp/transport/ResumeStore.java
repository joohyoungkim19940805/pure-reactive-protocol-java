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
