package com.byeolnaerim.prp.internal;

import com.byeolnaerim.prp.transport.ResumableTransport.Limits;
import com.byeolnaerim.prp.transport.ResumeStore;
import com.byeolnaerim.prp.StreamAcceptor;
import com.byeolnaerim.prp.core.CompactFrameCodec;
import com.byeolnaerim.prp.core.FrameCodec;
import com.byeolnaerim.prp.core.FrameKind;
import com.byeolnaerim.prp.core.ProtocolFrame;
import com.byeolnaerim.prp.core.ProtocolLimits;
import com.byeolnaerim.prp.transport.LaneRequirements;
import com.byeolnaerim.prp.transport.MemoryTransport;
import com.byeolnaerim.prp.transport.ResumableTransport;
import java.nio.ByteBuffer;
import java.math.BigInteger;
import java.util.List;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SessionCheckpointTest {
    private static class Store implements ResumeStore.Reactive {
        private Snapshot image;
        private int bases, changes;
        @Override public Snapshot load(String key, int maxBytes) { throw new AssertionError("synchronous read"); }
        @Override public CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
            return CompletableFuture.completedFuture(image);
        }
        @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long rev, long expires, byte[] bytes) {
            if (rev != (image == null ? 0 : image.revision())) return CompletableFuture.completedFuture(false);
            bases++;
            image = bytes == null ? null : new Snapshot(rev + 1, bytes);
            return CompletableFuture.completedFuture(true);
        }
        @Override public CompletionStage<Boolean> appendAsync(String key, long rev, long expires, byte[] delta) {
            if (image == null || image.revision() != rev) return CompletableFuture.completedFuture(false);
            changes++;
            var bytes = Arrays.copyOf(image.bytes(), image.bytes().length + delta.length);
            System.arraycopy(delta, 0, bytes, image.bytes().length, delta.length);
            image = new Snapshot(rev + 1, bytes);
            return CompletableFuture.completedFuture(true);
        }
    }

    private static SessionCheckpoint seed(Store store, Limits limits) {
        var checkpoint = new SessionCheckpoint(store, limits, "scope", new byte[32], null);
        checkpoint.record(new byte[]{1}, false);
        checkpoint.record(new byte[]{2}, true);
        return checkpoint;
    }

    @Test void interruptedRestoreDoesNotRetireThePreviousOwnersCheckpoint() throws Exception {
        var reading = new CompletableFuture<ResumeStore.Snapshot>();
        var release = new CompletableFuture<ResumeStore.Snapshot>();
        Store store = new Store() {
            @Override public CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
                return super.loadAsync(key, maxBytes).thenCompose(s -> reading.complete(s)
                    ? release : CompletableFuture.completedFuture(s));
            }
        };
        seed(store, Limits.DEFAULT).saveAsync(0, 1, 1, 1, 1, n -> fail()).toCompletableFuture().get();
        try (var registry = new ResumableTransport.Registry(1, Limits.DEFAULT, store,
                org.mockito.Mockito.mock(StreamAcceptor.class))) {
            var pair = MemoryTransport.pair();
            var admission = registry.accept(pair.right(), "scope").toCompletableFuture();
            var lane = pair.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(128)))
                .toCompletableFuture().get(2, TimeUnit.SECONDS);
            byte[] resume = ByteBuffer.allocate(53).putInt(0x50525331).put((byte) 3).put(new byte[32])
                .putLong(1).putLong(1).array();
            lane.write(resume).toCompletableFuture().get(2, TimeUnit.SECONDS);
            var snapshot = reading.get(2, TimeUnit.SECONDS);
            assertTrue(admission.cancel(false));
            release.complete(snapshot);
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while (registry.size() != 0 && System.nanoTime() < deadline) Thread.sleep(5);
            assertEquals(0, registry.size());
            // The next attempt must still be able to load the original session.
            var retry = MemoryTransport.pair();
            var next = registry.accept(retry.right(), "scope");
            retry.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(128)))
                .thenCompose(l -> l.write(resume)).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(next.toCompletableFuture().get(2, TimeUnit.SECONDS).isPresent());
            assertEquals(snapshot.revision() + 1, store.image.revision());
        }
    }

    @Test void onlyHeartbeatReceiptsCanWaitForRenewal() throws Exception {
        for (boolean compact : new boolean[]{false, true}) {
            var store = new Store();
            var checkpoint = seed(store, Limits.DEFAULT);
            checkpoint.configure(compact, ProtocolLimits.DEFAULT, ProtocolLimits.DEFAULT);
            for (var kind : List.of(FrameKind.PING, FrameKind.PONG, FrameKind.SIGNAL)) {
                var frame = new ProtocolFrame(kind, BigInteger.ZERO, BigInteger.ONE, 0, 0, List.of(),
                    ByteBuffer.allocate(8).putLong(1).array());
                byte[] raw = compact ? CompactFrameCodec.encode(frame, ProtocolLimits.DEFAULT)
                    : FrameCodec.encode(frame, ProtocolLimits.DEFAULT);
                assertEquals(kind != FrameKind.SIGNAL, checkpoint.recordAndCheckProbe(raw, true));
            }
        }
    }

    @Test void deltaReplayPrunesAcknowledgedFramesAndRotatesBases() throws Exception {
        var store = new Store();
        var checkpoint = seed(store, Limits.DEFAULT);
        for (int i = 1; i <= 40; i++) {
            checkpoint.saveAsync(0, i, Math.max(0, i - 2), i, i, n -> new byte[]{(byte) n}).toCompletableFuture().get();
        }
        assertEquals(2, store.bases);
        assertEquals(38, store.changes);
        assertTrue(checkpoint.ownsRevisionAsync().toCompletableFuture().get());
        assertFalse(seed(store, Limits.DEFAULT).loadAsync(0, 40).toCompletableFuture().get());
        assertFalse(seed(store, Limits.DEFAULT).loadAsync(1, 37).toCompletableFuture().get());
        var next = seed(store, Limits.DEFAULT);
        assertTrue(next.loadAsync(1, 38).toCompletableFuture().get());
        assertEquals(40, next.received);
        assertEquals(2, next.unconfirmed.size());
        assertArrayEquals(new byte[]{39}, next.unconfirmed.getFirst());
        assertArrayEquals(new byte[]{40}, next.unconfirmed.getLast());
        next.saveAsync(1, 40, 40, 40, 40, n -> fail()).toCompletableFuture().get();
        assertEquals(3, store.bases);
        assertFalse(checkpoint.ownsRevisionAsync().toCompletableFuture().get());
        checkpoint.retireAsync().toCompletableFuture().get();
        assertTrue(next.ownsRevisionAsync().toCompletableFuture().get());
    }

    @Test void snapshotsReplaceDeltasBeforeExceedingBudgetAndRejectTrailingDamage() throws Exception {
        var store = new Store();
        var limits = new Limits(Limits.DEFAULT.window(), Limits.DEFAULT.attemptTimeout(), 8, 150, 64);
        var checkpoint = seed(store, limits);
        for (int i = 1; i <= 5; i++) {
            checkpoint.saveAsync(0, i, 0, 1, 1, n -> new byte[]{3}).toCompletableFuture().get();
            assertTrue(store.image.bytes().length <= 150);
        }
        assertTrue(store.bases > 1);
        assertTrue(store.changes > 0);
        var bytes = Arrays.copyOf(store.image.bytes(), store.image.bytes().length + 4);
        store.image = new ResumeStore.Snapshot(store.image.revision(), bytes);
        assertFalse(seed(store, limits).loadAsync(1, 0).toCompletableFuture().get());
    }
}
