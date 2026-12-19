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

    @Test void queuedBurstWaitsForOneCommitBeforeDeliveryAndReceipt() throws Exception {
        var limits = new Limits(Limits.DEFAULT.window(), Limits.DEFAULT.attemptTimeout(), 32, 4096, 256);
        var commits = new java.util.concurrent.LinkedBlockingQueue<CompletableFuture<Boolean>>();
        Store store = new Store() {
            @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expiry, byte[] delta) {
                var gate = new CompletableFuture<Boolean>();
                commits.add(gate);
                return gate.thenCompose(ok -> super.appendAsync(key, revision, expiry, delta));
            }
        };
        try (var registry = new ResumableTransport.Registry(1, limits, store, org.mockito.Mockito.mock(StreamAcceptor.class))) {
            var pair = MemoryTransport.pair();
            var admission = registry.accept(pair.right(), "scope").toCompletableFuture();
            var wire = pair.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(269)))
                .toCompletableFuture().get(2, TimeUnit.SECONDS);
            var replies = collect(wire.incoming());
            wire.write(new byte[]{80, 82, 83, 49, 1}).toCompletableFuture().get();
            var server = (ResumableTransport.Recovery) admission.get(2, TimeUnit.SECONDS).orElseThrow()
                .connect().toCompletableFuture().get();
            assertEquals(2, replies.poll(2, TimeUnit.SECONDS)[4]);
            var lane = server.openLane(LaneRequirements.reliableOrdered(256)).toCompletableFuture().get();
            var input = collect(lane.incoming());
            wire.write(record(1, new byte[]{1})).toCompletableFuture().get();
            assertArrayEquals(new byte[]{1}, input.poll(2, TimeUnit.SECONDS));
            assertEquals(7, replies.poll(2, TimeUnit.SECONDS)[4]);
            ((ResumableTransport.Probes) server).enableProbes();
            server.checkpoint().configure(false, ProtocolLimits.DEFAULT, ProtocolLimits.DEFAULT);
            lane.write(new byte[]{2}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(6, replies.poll(2, TimeUnit.SECONDS)[4]);

            CompletableFuture<Boolean> first = null;
            for (int i = 2; i <= 6; i++) {
                var signal = new ProtocolFrame(FrameKind.SIGNAL, BigInteger.ZERO, BigInteger.valueOf(i),
                    0, 0, List.of(), new byte[]{(byte) i});
                wire.write(record(i, FrameCodec.encode(signal, ProtocolLimits.DEFAULT))).toCompletableFuture().get();
                if (i == 2) first = commits.poll(2, TimeUnit.SECONDS);
            }
            assertNotNull(first);
            var ping = ByteBuffer.allocate(13).putInt(0x50525331).put((byte) 8).putLong(99).array();
            wire.write(ping).toCompletableFuture().get(2, TimeUnit.SECONDS);
            var pong = replies.poll(2, TimeUnit.SECONDS);
            assertNotNull(pong);
            assertEquals(9, pong[4]);
            assertEquals(99, ByteBuffer.wrap(pong).getLong(5));
            assertTrue(input.isEmpty() && replies.isEmpty() && commits.isEmpty());
            first.complete(true);
            var second = commits.poll(2, TimeUnit.SECONDS);
            assertEquals(2, FrameCodec.decode(input.poll(2, TimeUnit.SECONDS), ProtocolLimits.DEFAULT).payload()[0]);
            assertEquals(2, ByteBuffer.wrap(replies.poll(2, TimeUnit.SECONDS)).getLong(5));
            assertTrue(input.isEmpty() && replies.isEmpty());
            second.complete(true);
            for (int i = 3; i <= 6; i++)
                assertEquals(i, FrameCodec.decode(input.poll(2, TimeUnit.SECONDS), ProtocolLimits.DEFAULT).payload()[0]);
            assertEquals(6, ByteBuffer.wrap(replies.poll(2, TimeUnit.SECONDS)).getLong(5));
            assertTrue(commits.isEmpty());
            server.close(null, "test complete").toCompletableFuture().get(2, TimeUnit.SECONDS);
        }
    }

    @Test void detachedEpochUsesOneConditionalWriteBeforeReplyAndRejectsStaleOwner() throws Exception {
        for (boolean owned : List.of(true, false)) verifyDetachedFence(owned);
    }

    private void verifyDetachedFence(boolean owned) throws Exception {
        var limits = new Limits(Limits.DEFAULT.window(), Limits.DEFAULT.attemptTimeout(), 128, 65536, 256);
        var entered = new CompletableFuture<Void>();
        var release = new CompletableFuture<Boolean>();
        class FenceStore extends Store {
            volatile boolean detached;
            @Override public CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
                throw new AssertionError("Redundant read during detached resume");
            }
            @Override public CompletionStage<Boolean> appendAsync(String key, long rev, long expires, byte[] delta) {
                if (!detached) return super.appendAsync(key, rev, expires, delta);
                entered.complete(null);
                return release.thenCompose(ok -> ok ? super.appendAsync(key, rev, expires, delta)
                    : CompletableFuture.completedFuture(false));
            }
        }
        var store = new FenceStore();
        try (var registry = new ResumableTransport.Registry(1, limits, store, org.mockito.Mockito.mock(StreamAcceptor.class))) {
            var pair = MemoryTransport.pair();
            var admission = registry.accept(pair.right(), "scope").toCompletableFuture();
            var wire = pair.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(269)))
                .toCompletableFuture().get(2, TimeUnit.SECONDS);
            var replies = collect(wire.incoming());
            wire.write(new byte[]{80, 82, 83, 49, 1}).toCompletableFuture().get();
            var server = (ResumableTransport.Probes) admission.get(2, TimeUnit.SECONDS).orElseThrow()
                .connect().toCompletableFuture().get();
            var token = Arrays.copyOfRange(replies.poll(2, TimeUnit.SECONDS), 5, 37);
            var lane = server.openLane(LaneRequirements.reliableOrdered(256)).toCompletableFuture().get();
            wire.write(record(1, new byte[]{1})).toCompletableFuture().get();
            assertEquals(7, replies.poll(2, TimeUnit.SECONDS)[4]);
            server.enableProbes();
            server.checkpoint().configure(false, ProtocolLimits.DEFAULT, ProtocolLimits.DEFAULT);
            lane.write(new byte[]{2}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(6, replies.poll(2, TimeUnit.SECONDS)[4]);
            var paused = new CompletableFuture<Void>();
            server.listen(value -> { if (value) paused.complete(null); });
            server.interrupt();
            paused.get(2, TimeUnit.SECONDS);
            store.detached = true;
            var other = MemoryTransport.pair();
            var reattach = registry.accept(other.right(), "scope").toCompletableFuture();
            var next = other.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(269)))
                .toCompletableFuture().get(2, TimeUnit.SECONDS);
            var responses = collect(next.incoming());
            next.write(ByteBuffer.allocate(53).putInt(0x50525331).put((byte) 3).put(token).putLong(1).putLong(1).array())
                .toCompletableFuture().get();
            entered.get(2, TimeUnit.SECONDS);
            assertTrue(responses.isEmpty());
            assertFalse(reattach.isDone());
            release.complete(owned);
            if (owned) {
                assertTrue(reattach.get(2, TimeUnit.SECONDS).isEmpty());
                assertEquals(4, responses.poll(2, TimeUnit.SECONDS)[4]);
            } else {
                assertThrows(java.util.concurrent.ExecutionException.class, () -> reattach.get(2, TimeUnit.SECONDS));
                assertTrue(responses.isEmpty());
            }
        }
    }

    @Test void fullDurableInputOnlyAcknowledgesAdmittedFramesAcrossReplacement() throws Exception {
        var limits = new Limits(Limits.DEFAULT.window(), Limits.DEFAULT.attemptTimeout(), 128, 65536, 256);
        try (var registry = new ResumableTransport.Registry(1, limits, new Store(), org.mockito.Mockito.mock(StreamAcceptor.class))) {
            var pair = MemoryTransport.pair();
            var admission = registry.accept(pair.right(), "scope").toCompletableFuture();
            var wire = pair.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(269)))
                .toCompletableFuture().get(2, TimeUnit.SECONDS);
            var replies = collect(wire.incoming());
            wire.write(new byte[]{80, 82, 83, 49, 1}).toCompletableFuture().get();
            var server = (ResumableTransport.Probes) admission.get(2, TimeUnit.SECONDS).orElseThrow()
                .connect().toCompletableFuture().get();
            var token = Arrays.copyOfRange(replies.poll(2, TimeUnit.SECONDS), 5, 37);
            var lane = server.openLane(LaneRequirements.reliableOrdered(256)).toCompletableFuture().get();
            wire.write(record(1, new byte[]{1})).toCompletableFuture().get();
            assertEquals(7, replies.poll(2, TimeUnit.SECONDS)[4]);
            server.enableProbes();
            server.checkpoint().configure(false, ProtocolLimits.DEFAULT, ProtocolLimits.DEFAULT);
            lane.write(new byte[]{2}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(6, replies.poll(2, TimeUnit.SECONDS)[4]);
            for (int i = 2; i <= 66; i++) {
                var signal = new ProtocolFrame(FrameKind.SIGNAL, BigInteger.ZERO, BigInteger.valueOf(i),
                    0, 0, List.of(), new byte[]{(byte) i});
                wire.write(record(i, FrameCodec.encode(signal, ProtocolLimits.DEFAULT))).toCompletableFuture().get();
            }
            long received = 1;
            while (received < 64) received = ByteBuffer.wrap(replies.poll(2, TimeUnit.SECONDS)).getLong(5);
            assertEquals(64, received);
            assertNull(replies.poll(100, TimeUnit.MILLISECONDS));

            var other = MemoryTransport.pair();
            var reattach = registry.accept(other.right(), "scope").toCompletableFuture();
            var next = other.left().connect().thenCompose(c -> c.openLane(LaneRequirements.reliableOrdered(269)))
                .toCompletableFuture().get(2, TimeUnit.SECONDS);
            var responses = collect(next.incoming());
            next.write(ByteBuffer.allocate(53).putInt(0x50525331).put((byte) 3).put(token).putLong(1).putLong(1).array())
                .toCompletableFuture().get();
            assertTrue(reattach.get(2, TimeUnit.SECONDS).isEmpty());
            assertEquals(64, ByteBuffer.wrap(responses.poll(2, TimeUnit.SECONDS)).getLong(13));
            var replay = new ProtocolFrame(FrameKind.SIGNAL, BigInteger.ZERO, BigInteger.valueOf(65),
                0, 0, List.of(), new byte[]{99});
            next.write(record(65, FrameCodec.encode(replay, ProtocolLimits.DEFAULT))).toCompletableFuture().get();
            var input = collect(lane.incoming());
            assertArrayEquals(new byte[]{1}, input.poll(2, TimeUnit.SECONDS));
            for (int i = 2; i <= 65; i++)
                assertEquals(i == 65 ? 99 : i, FrameCodec.decode(input.poll(2, TimeUnit.SECONDS), ProtocolLimits.DEFAULT).payload()[0]);
            assertEquals(65, ByteBuffer.wrap(responses.poll(2, TimeUnit.SECONDS)).getLong(5));
            assertTrue(input.isEmpty());
        }
    }

    private static byte[] record(long position, byte[] data) {
        return ByteBuffer.allocate(13 + data.length).putInt(0x50525331).put((byte) 6).putLong(position).put(data).array();
    }

    private static java.util.concurrent.BlockingQueue<byte[]> collect(java.util.concurrent.Flow.Publisher<byte[]> source) {
        var queue = new java.util.concurrent.LinkedBlockingQueue<byte[]>();
        source.subscribe(new java.util.concurrent.Flow.Subscriber<>() {
            @Override public void onSubscribe(java.util.concurrent.Flow.Subscription s) { s.request(Long.MAX_VALUE); }
            @Override public void onNext(byte[] bytes) { queue.add(bytes); }
            @Override public void onComplete() {}
            @Override public void onError(Throwable error) { fail(error); }
        });
        return queue;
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
