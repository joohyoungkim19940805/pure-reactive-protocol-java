package com.byeolnaerim.prp.integration;

import static org.junit.jupiter.api.Assertions.*;

import com.byeolnaerim.prp.ReactiveSession;
import com.byeolnaerim.prp.ReactiveStream;
import com.byeolnaerim.prp.SessionState;
import com.byeolnaerim.prp.StreamMessage;
import com.byeolnaerim.prp.StreamAcceptor;
import com.byeolnaerim.prp.transport.FileResumeStore;
import com.byeolnaerim.prp.transport.ResumeStore;
import com.byeolnaerim.prp.core.LivenessOptions;
import com.byeolnaerim.prp.core.ProtocolLimits;
import com.byeolnaerim.prp.core.PrpRuntime;
import com.byeolnaerim.prp.profile.rpc.BinaryPayloadCodec;
import com.byeolnaerim.prp.profile.rpc.RpcHandlers;
import com.byeolnaerim.prp.profile.rpc.RpcPeer;
import com.byeolnaerim.prp.profile.rpc.RpcProfile;
import com.byeolnaerim.prp.transport.LaneRequirements;
import com.byeolnaerim.prp.transport.MemoryTransport;
import com.byeolnaerim.prp.transport.ReactiveTransport;
import com.byeolnaerim.prp.transport.ResumableTransport;
import com.byeolnaerim.prp.transport.TransportCloseEvent;
import com.byeolnaerim.prp.transport.TransportConnection;
import com.byeolnaerim.prp.transport.TransportDescription;
import com.byeolnaerim.prp.transport.TransportLane;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.locks.LockSupport;
import org.junit.jupiter.api.Test;

class StreamLifecycleConcurrencyTest {
    @Test
    void delayedCheckpointsHoldWelcomeWithoutBlockingOtherSessions() throws Exception {
        var release = new CompletableFuture<Boolean>();
        var queued = new CountDownLatch(20);
        ResumeStore store = new ResumeStore() {
            @Override public Snapshot load(String key, int max) { throw new AssertionError(); }
            @Override public boolean compareAndSet(String key, long rev, long expiry, byte[] payload) {
                throw new AssertionError("synchronous save");
            }
            @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long rev, long expiry, byte[] payload) {
                if (queued.getCount() == 0) return CompletableFuture.completedFuture(true);
                queued.countDown();
                return release;
            }
        };
        StreamAcceptor rebind = new StreamAcceptor() {
            public boolean accepts(ReactiveSession session, ReactiveStream stream) { return false; }
            public CompletionStage<Void> handle(ReactiveSession session, ReactiveStream stream) {
                throw new AssertionError();
            }
        };
        var runtime = PrpRuntime.builder().build();
        try (var registry = new ResumableTransport.Registry(21, ResumableTransport.Limits.DEFAULT, store, rebind)) {
            ReactiveTransport dial = new ReactiveTransport() {
                public String id() { return "slow-store"; }
                public CompletionStage<TransportConnection> connect() {
                    var pair = MemoryTransport.pair();
                    registry.accept(pair.right(), "user").thenAccept(fresh -> fresh.ifPresent(runtime::accept));
                    return pair.left().connect();
                }
            };
            var blocked = new java.util.ArrayList<CompletableFuture<ReactiveSession>>();
            for (int i = 0; i < 20; i++)
                blocked.add(runtime.connect(new ResumableTransport(dial)).toCompletableFuture());
            assertTrue(queued.await(3, TimeUnit.SECONDS));
            var other = runtime.connect(new ResumableTransport(dial)).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(blocked.stream().noneMatch(CompletableFuture::isDone));
            release.complete(true);
            for (var pending : blocked) pending.get(3, TimeUnit.SECONDS).close();
            other.close();
        } finally { release.complete(false); }
    }

    @Test
    void probesBypassBlockedCommitWithoutMakingAnRpcVisibleEarly() throws Exception {
        var blocked = new AtomicBoolean();
        var started = new CountDownLatch(1);
        var release = new CompletableFuture<Boolean>();
        ResumeStore store = new ResumeStore() {
            @Override public Snapshot load(String key, int max) { throw new AssertionError("unexpected recovery"); }
            @Override public boolean compareAndSet(String key, long rev, long expiry, byte[] bytes) {
                throw new AssertionError("synchronous write");
            }
            @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long rev, long expiry, byte[] bytes) {
                if (!blocked.get()) return CompletableFuture.completedFuture(true);
                started.countDown();
                return release;
            }
        };
        var invoked = new AtomicBoolean();
        var heartbeat = new LivenessOptions(Duration.ofMillis(100), Duration.ofMillis(800));
        var server = PrpRuntime.builder().liveness(heartbeat)
            .extension(new RpcProfile(BinaryPayloadCodec.INSTANCE)
                .register("echo", RpcHandlers.<byte[], byte[]>builder(byte[].class)
                    .requestResponse((value, context) -> {
                        invoked.set(true);
                        return CompletableFuture.completedFuture(value);
                    }).build())).build();
        var client = PrpRuntime.builder().liveness(heartbeat).extension(new RpcProfile(BinaryPayloadCodec.INSTANCE)).build();
        var accepted = new CompletableFuture<ReactiveSession>();
        var states = new LinkedBlockingQueue<SessionState>();
        try (var registry = new ResumableTransport.Registry(1, ResumableTransport.Limits.DEFAULT, store,
                org.mockito.Mockito.mock(StreamAcceptor.class))) {
            var carrier = new ReactiveTransport() {
                public String id() { return "stalled"; }
                public CompletionStage<TransportConnection> connect() {
                    var pair = MemoryTransport.pair();
                    registry.accept(pair.right(), "scope").thenAccept(next -> next.ifPresent(t ->
                        server.accept(t).thenAccept(accepted::complete)));
                    return pair.left().connect();
                }
            };
            var session = client.connect(new ResumableTransport(carrier, ResumableTransport.Limits.DEFAULT))
                    .toCompletableFuture().get(3, TimeUnit.SECONDS);
            var remote = accepted.get(3, TimeUnit.SECONDS);
            assertTrue(session.supports(ResumableTransport.PROBES));
            session.onStateChange(states::add);
            remote.onStateChange(states::add);
            blocked.set(true);
            byte[] payload = {42};
            var reply = new RpcPeer(session).requestResponse("echo", payload, byte[].class).toCompletableFuture();
            assertTrue(started.await(2, TimeUnit.SECONDS));
            assertNull(states.poll(1800, TimeUnit.MILLISECONDS));
            assertFalse(invoked.get());
            assertFalse(reply.isDone());
            blocked.set(false);
            release.complete(true);
            assertArrayEquals(payload, reply.get(2, TimeUnit.SECONDS));
            assertTrue(states.isEmpty(), states::toString);
            session.close().toCompletableFuture().get(2, TimeUnit.SECONDS);
        } finally { release.complete(false); }
    }

    @Test
    void repeatedSlowCommitsPreserveRpcAndHeartbeatDeadlines() throws Exception {
        var delay = CompletableFuture.delayedExecutor(400, TimeUnit.MILLISECONDS);
        ResumeStore store = new ResumeStore() {
            private long revision;
            @Override public Snapshot load(String key, int max) { throw new AssertionError("unexpected resume"); }
            @Override public boolean compareAndSet(String key, long rev, long expiry, byte[] image) {
                throw new AssertionError("synchronous write");
            }
            @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long rev, long expiry, byte[] payload) {
                return CompletableFuture.supplyAsync(() -> {
                    if (rev != revision) return false;
                    revision++;
                    return true;
                }, delay);
            }
        };
        var limits = ProtocolLimits.builder().maxFrameBytes(65536).maxAttributeBytes(8192).maxAttributeValueBytes(8192).build();
        var heartbeat = new LivenessOptions(Duration.ofSeconds(2), Duration.ofSeconds(8));
        var server = PrpRuntime.builder().limits(limits).liveness(heartbeat)
            .extension(new RpcProfile(BinaryPayloadCodec.INSTANCE)
                .register("echo", RpcHandlers.<byte[], byte[]>builder(byte[].class)
                    .requestResponse((value, context) -> CompletableFuture.completedFuture(value)).build())).build();
        var client = PrpRuntime.builder().limits(limits).liveness(heartbeat)
            .extension(new RpcProfile(BinaryPayloadCodec.INSTANCE)).build();
        var budget = new ResumableTransport.Limits(Duration.ofSeconds(30), Duration.ofSeconds(5), 512, 2 << 20, 65536);
        try (var registry = new ResumableTransport.Registry(1, budget, store, org.mockito.Mockito.mock(StreamAcceptor.class))) {
            var carrier = new ReactiveTransport() {
                public String id() { return "delayed"; }
                public CompletionStage<TransportConnection> connect() {
                    var pair = MemoryTransport.pair();
                    registry.accept(pair.right(), "test").thenAccept(next -> next.ifPresent(server::accept));
                    return pair.left().connect();
                }
            };
            var session = client.connect(new ResumableTransport(carrier, budget)).toCompletableFuture().get(8, TimeUnit.SECONDS);
            var states = new LinkedBlockingQueue<SessionState>();
            session.onStateChange(states::add);
            var rpc = new RpcPeer(session);
            for (int i = 0; i < 3; i++) {
                byte[] payload = {(byte) i};
                assertArrayEquals(payload, rpc.requestResponse("echo", payload, byte[].class)
                    .toCompletableFuture().get(8, TimeUnit.SECONDS));
            }
            assertEquals(SessionState.READY, session.state());
            assertTrue(states.isEmpty(), states::toString);
            session.close().toCompletableFuture().get(8, TimeUnit.SECONDS);
        }
    }

    @Test
    void resumeRetainsBothStreamHalvesAndReplaysTheUnsentFrameOnlyOnce() throws Exception {
        try (var registry = new ResumableTransport.Registry(1, ResumableTransport.Limits.DEFAULT)) {
            var runtime = PrpRuntime.builder().compactFrames(true).build();
            var server = new CompletableFuture<ReactiveSession>();
            class Dial implements ReactiveTransport {
                volatile PausingTransport paused;
                @Override public String id() { return "resume-test"; }
                @Override public CompletionStage<TransportConnection> connect() {
                    var pair = MemoryTransport.pair();
                    registry.accept(pair.right(), "user").thenAccept(fresh ->
                        fresh.ifPresent(transport -> runtime.accept(transport).thenAccept(server::complete)));
                    paused = new PausingTransport(pair.left());
                    return paused.connect();
                }
            }
            Dial dial = new Dial();
            var client = runtime.connect(new ResumableTransport(dial)).toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertTrue(client.supports(ResumableTransport.CAPABILITY));
            var remote = new CompletableFuture<ReactiveStream>();
            server.get(2, TimeUnit.SECONDS).subscribe(new Flow.Subscriber<>() {
                @Override public void onSubscribe(Flow.Subscription subscription) { subscription.request(1); }
                @Override public void onNext(ReactiveStream stream) { remote.complete(stream); }
                @Override public void onError(Throwable error) { remote.completeExceptionally(error); }
                @Override public void onComplete() {}
            });
            var states = new LinkedBlockingQueue<SessionState>();
            client.onStateChange(states::add);
            var a = client.open().toCompletableFuture().get(2, TimeUnit.SECONDS);
            var b = remote.get(2, TimeUnit.SECONDS);
            Messages fromClient = new Messages(), fromServer = new Messages();
            a.subscribe(fromServer);
            b.subscribe(fromClient);
            a.send(new byte[]{1}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[]{1}, fromClient.items.poll(2, TimeUnit.SECONDS));
            PausingTransport first = dial.paused;
            first.pauseNextWrite();
            var pending = a.send(new byte[]{2}).toCompletableFuture();
            first.entered.get(2, TimeUnit.SECONDS);
            first.heldLane.close("broken").toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(SessionState.RESUMING, states.poll(2, TimeUnit.SECONDS));
            assertEquals(SessionState.READY, states.poll(2, TimeUnit.SECONDS));
            pending.get(2, TimeUnit.SECONDS);
            first.held.completeExceptionally(new IllegalStateException("late write error"));
            b.send(new byte[]{3}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[]{2}, fromClient.items.poll(2, TimeUnit.SECONDS));
            assertArrayEquals(new byte[]{3}, fromServer.items.poll(2, TimeUnit.SECONDS));
            a.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
            b.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
            fromClient.ended.get(2, TimeUnit.SECONDS);
            fromServer.ended.get(2, TimeUnit.SECONDS);
            assertTrue(fromClient.items.isEmpty());
            assertTrue(fromServer.items.isEmpty());
            client.close().toCompletableFuture().get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void restartRestoresCompactStreamsAndSkipsAlreadyDeliveredData(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var runtime = PrpRuntime.builder().compactFrames(true).build();
        var sessions = new LinkedBlockingQueue<ReactiveSession>();
        var streams = new LinkedBlockingQueue<ReactiveStream>();
        StreamAcceptor rebind = new StreamAcceptor() {
            public boolean accepts(ReactiveSession session, ReactiveStream stream) { return true; }
            public CompletionStage<Void> handle(ReactiveSession session, ReactiveStream stream) {
                streams.add(stream);
                return CompletableFuture.completedFuture(null);
            }
        };
        var server = PrpRuntime.builder().compactFrames(true).streamAcceptor(rebind).build();
        class Dial implements ReactiveTransport {
            volatile ResumableTransport.Registry target;
            public String id() { return "restart"; }
            public CompletionStage<TransportConnection> connect() {
                var pair = MemoryTransport.pair();
                target.accept(pair.right(), "user").thenAccept(fresh -> fresh.ifPresent(
                    transport -> server.accept(transport).thenAccept(sessions::add)));
                return pair.left().connect();
            }
        }
        try (var first = new ResumableTransport.Registry(1, ResumableTransport.Limits.DEFAULT, new FileResumeStore(dir), rebind);
             var second = new ResumableTransport.Registry(1, ResumableTransport.Limits.DEFAULT, new FileResumeStore(dir), rebind)) {
            var dial = new Dial();
            dial.target = first;
            var client = runtime.connect(new ResumableTransport(dial)).toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(client.sessionId(), sessions.poll(2, TimeUnit.SECONDS).sessionId());
            var local = client.open().toCompletableFuture().get(2, TimeUnit.SECONDS);
            var remote = streams.poll(2, TimeUnit.SECONDS);
            Messages before = new Messages(), after = new Messages(), replies = new Messages();
            remote.subscribe(before);
            local.subscribe(replies);
            local.send(new byte[]{1}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[]{1}, before.items.poll(2, TimeUnit.SECONDS));
            remote.send(new byte[]{2}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[]{2}, replies.items.poll(2, TimeUnit.SECONDS));
            dial.target = second;
            first.close();
            var restored = sessions.poll(4, TimeUnit.SECONDS);
            assertNotNull(restored);
            assertEquals(client.sessionId(), restored.sessionId());
            ReactiveStream resumed = streams.poll(2, TimeUnit.SECONDS);
            assertEquals(local.id(), resumed.id());
            resumed.subscribe(after);
            local.send(new byte[]{3}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[]{3}, after.items.poll(2, TimeUnit.SECONDS));
            resumed.send(new byte[]{4}).toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertArrayEquals(new byte[]{4}, replies.items.poll(2, TimeUnit.SECONDS));
            var another = client.open().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertEquals(another.id(), streams.poll(2, TimeUnit.SECONDS).id());
            client.close().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(after.items.isEmpty());
            assertTrue(replies.items.isEmpty());
        }
    }

    @Test
    void silentPeerGetsOneProbeBeforeTheOriginalDeadline() throws Exception {
        var pair = MemoryTransport.pair();
        var wire = new PausingTransport(pair.left());
        var server = PrpRuntime.defaults().accept(pair.right());
        var client = PrpRuntime.builder().liveness(new LivenessOptions(Duration.ofMillis(50), Duration.ofMillis(400)))
            .build().connect(wire).toCompletableFuture().get(2, TimeUnit.SECONDS);
        var states = new LinkedBlockingQueue<SessionState>();
        client.onStateChange(states::add);
        wire.discard = true;
        assertEquals(SessionState.DETACHED, states.poll(2, TimeUnit.SECONDS));
        assertEquals(1, wire.discarded);
        server.toCompletableFuture().get().close().toCompletableFuture().get(2, TimeUnit.SECONDS);
    }

    @Test
    void silentPeerExpiresWhileWriterIsStuckAndRejectsPendingSignal() throws Exception {
        MemoryTransport.Pair pair = MemoryTransport.pair();
        PausingTransport wire = new PausingTransport(pair.left());
        var server = PrpRuntime.defaults().accept(pair.right());
        var client = PrpRuntime.builder().liveness(new LivenessOptions(Duration.ofMillis(40), Duration.ofMillis(250)))
            .build().connect(wire).toCompletableFuture().get(2, TimeUnit.SECONDS);
        wire.pauseNextWrite();
        var pending = client.signal(List.of()).toCompletableFuture();
        wire.entered.get(1, TimeUnit.SECONDS);
        assertThrows(java.util.concurrent.ExecutionException.class, () -> pending.get(2, TimeUnit.SECONDS));
        assertEquals(SessionState.DETACHED, client.state());
        server.toCompletableFuture().join().close().toCompletableFuture().get(2, TimeUnit.SECONDS);
    }

    @Test
    void closeDeadlineReleasesBlockedWriterAndCoalescesConcurrentClose() throws Exception {
        MemoryTransport.Pair pair = MemoryTransport.pair();
        PausingTransport wire = new PausingTransport(pair.left());
        PrpRuntime.defaults().accept(pair.right());
        var client = PrpRuntime.builder().closeTimeout(Duration.ofMillis(50)).build().connect(wire)
            .toCompletableFuture().get(2, TimeUnit.SECONDS);
        wire.pauseNextWrite();
        var pending = client.signal(List.of()).toCompletableFuture();
        wire.entered.get(1, TimeUnit.SECONDS);
        var close = client.close("done");
        assertSame(close, client.close());
        close.toCompletableFuture().get(1, TimeUnit.SECONDS);
        assertEquals(SessionState.CLOSED, client.state());
        assertTrue(pending.isCompletedExceptionally());
    }

    @Test
    void synchronousCompleteDoesNotHoldStreamMonitorWhileWaitingForSession() throws Exception {
        raceIncomingCompleteWithLocalWrite(false);
    }

    @Test
    void synchronousSendDoesNotHoldStreamMonitorWhileWaitingForSession() throws Exception {
        raceIncomingCompleteWithLocalWrite(true);
    }

    private void raceIncomingCompleteWithLocalWrite(boolean send) throws Exception {
        Fixture fixture = new Fixture(false);
        Streams streams = fixture.open();
        Messages localMessages = new Messages(), remoteMessages = new Messages();
        streams.local.subscribe(localMessages);
        streams.remote.subscribe(remoteMessages);
        byte[] payload = new byte[] {1, 2, 3};
        CountDownLatch sessionHeld = new CountDownLatch(1);
        CompletableFuture<Void> writerDone = new CompletableFuture<>(), receiverDone = new CompletableFuture<>();
        Thread writer = daemon("prp-local-" + (send ? "send" : "complete"), writerDone, () -> {
            CompletionStage<Void> result = send ? streams.local.send(payload) : streams.local.complete();
            result.toCompletableFuture().get(2, TimeUnit.SECONDS);
        });
        Thread receiver = daemon("prp-incoming-complete", receiverDone, () -> {
            // Session lifecycle/stream retirement owns this same monitor before
            // consulting a stream. Hold it here to place that ordering exactly,
            // then deliver a real peer COMPLETE through MemoryTransport.
            synchronized (fixture.client) {
                sessionHeld.countDown();
                awaitBlockedOn(writer, fixture.client, Thread.currentThread());
                streams.remote.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
            }
        });
        receiver.start();
        assertTrue(sessionHeld.await(2, TimeUnit.SECONDS), "Receiver did not acquire the session monitor");
        writer.start();
        // On the unfixed implementation these daemon threads form a real ABBA
        // cycle. Bound the assertion without blocking the JUnit/test JVM thread.
        assertDoesNotThrow(() -> CompletableFuture.allOf(writerDone, receiverDone).get(3, TimeUnit.SECONDS),
            "A stream writer must release its monitor before waiting for the session monitor");
        if (send) {
            assertArrayEquals(payload, remoteMessages.items.poll(2, TimeUnit.SECONDS));
            streams.local.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
        }
        localMessages.ended.get(2, TimeUnit.SECONDS);
        remoteMessages.ended.get(2, TimeUnit.SECONDS);
        assertTrue(streams.local.closed());
        assertTrue(streams.remote.closed());
        assertEquals(SessionState.READY, fixture.client.state());
        assertEquals(SessionState.READY, fixture.server.state());
        Streams next = fixture.open();
        next.local.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
        next.remote.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
        assertTrue(next.local.closed(), "Completed streams must retire without poisoning subsequent streams");
        fixture.close();
    }

    @Test
    void pendingWritePreservesDataCompleteOrderAndCancellationReleasesCreditWaiter() throws Exception {
        Fixture fixture = new Fixture(true);
        Streams streams = fixture.open();
        Messages received = new Messages();
        streams.remote.subscribe(received);
        fixture.paused.pauseNextWrite();
        CompletableFuture<Void> first = streams.local.send(new byte[] {1}).toCompletableFuture();
        fixture.paused.entered.get(2, TimeUnit.SECONDS);
        CompletableFuture<Void> second = streams.local.send(new byte[] {2}).toCompletableFuture();
        CompletableFuture<Void> complete = streams.local.complete().toCompletableFuture();
        assertFalse(first.isDone());
        assertFalse(second.isDone(), "A later stream send must await its predecessor");
        assertFalse(complete.isDone(), "COMPLETE must await all preceding stream DATA");
        assertTrue(received.items.isEmpty());
        fixture.paused.resumeWrite();
        CompletableFuture.allOf(first, second, complete).get(2, TimeUnit.SECONDS);
        received.ended.get(2, TimeUnit.SECONDS);
        assertArrayEquals(new byte[] {1}, received.items.poll(2, TimeUnit.SECONDS));
        assertArrayEquals(new byte[] {2}, received.items.poll(2, TimeUnit.SECONDS));
        assertTrue(received.items.isEmpty());
        streams.remote.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
        assertTrue(streams.local.closed());

        Streams noCredit = fixture.open();
        CompletableFuture<Void> waiting = noCredit.local.send(new byte[] {3}).toCompletableFuture();
        assertFalse(waiting.isDone(), "DATA must wait for peer demand");
        noCredit.local.cancel("cancel blocked send").toCompletableFuture().get(2, TimeUnit.SECONDS);
        assertThrows(java.util.concurrent.ExecutionException.class, () -> waiting.get(2, TimeUnit.SECONDS));
        assertTrue(noCredit.local.closed());
        assertTrue(noCredit.remote.closed());
        fixture.close();
    }

    @Test
    void completedFragmentsReleaseReassemblyBudgetForFollowingItemsAndStreams() throws Exception {
        ProtocolLimits limits = new ProtocolLimits(1024, 512, 64, 128, 256,
            8192, 8192, 16, 16, 16, 1024 * 1024, 1024 * 1024, 64);
        Fixture fixture = new Fixture(false, limits);
        byte[] payload = new byte[8192];
        for (int index = 0; index < payload.length; index++) payload[index] = (byte) index;
        for (int streamIndex = 0; streamIndex < 2; streamIndex++) {
            Streams streams = fixture.open();
            Messages received = new Messages();
            streams.remote.subscribe(received);
            for (int item = 0; item < 3; item++) {
                payload[0] = (byte) (streamIndex * 3 + item);
                streams.local.send(payload).toCompletableFuture().get(2, TimeUnit.SECONDS);
                assertArrayEquals(payload, received.items.poll(2, TimeUnit.SECONDS),
                    "Each completed item must release the entire shared reassembly budget");
            }
            streams.local.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
            received.ended.get(2, TimeUnit.SECONDS);
            streams.remote.complete().toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertTrue(streams.local.closed());
            assertTrue(streams.remote.closed());
        }
        assertEquals(SessionState.READY, fixture.client.state());
        assertEquals(SessionState.READY, fixture.server.state());
        fixture.close();
    }

    private static void awaitBlockedOn(Thread writer, Object monitor, Thread owner) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (System.nanoTime() < deadline) {
            ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(writer.threadId());
            if (info != null && info.getThreadState() == Thread.State.BLOCKED
                && info.getLockOwnerId() == owner.threadId() && info.getLockInfo() != null
                && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(monitor)) return;
            if (writer.getState() == Thread.State.TERMINATED) fail("Writer terminated before the controlled session-lock contention");
            LockSupport.parkNanos(TimeUnit.MICROSECONDS.toNanos(100));
        }
        fail("Writer did not contend on the expected session monitor");
    }

    @FunctionalInterface private interface Checked { void run() throws Exception; }
    private static Thread daemon(String name, CompletableFuture<Void> result, Checked action) {
        Thread thread = new Thread(() -> {
            try { action.run(); result.complete(null); }
            catch (Throwable error) { result.completeExceptionally(error); }
        }, name);
        thread.setDaemon(true);
        return thread;
    }

    private record Streams(ReactiveStream local, ReactiveStream remote) {}
    private static final class Fixture {
        final ReactiveSession client, server;
        final PausingTransport paused;
        final BlockingQueue<ReactiveStream> incoming = new LinkedBlockingQueue<>();
        Fixture(boolean pause) throws Exception { this(pause, null); }
        Fixture(boolean pause, ProtocolLimits limits) throws Exception {
            MemoryTransport.Pair pair = MemoryTransport.pair();
            paused = pause ? new PausingTransport(pair.left()) : null;
            PrpRuntime runtime = limits == null ? PrpRuntime.defaults() : PrpRuntime.builder().limits(limits).build();
            CompletableFuture<ReactiveSession> accepting = runtime.accept(pair.right()).toCompletableFuture();
            client = runtime.connect(paused == null ? pair.left() : paused).toCompletableFuture().get(2, TimeUnit.SECONDS);
            server = accepting.get(2, TimeUnit.SECONDS);
            server.subscribe(new Flow.Subscriber<>() {
                @Override public void onSubscribe(Flow.Subscription subscription) { subscription.request(Long.MAX_VALUE); }
                @Override public void onNext(ReactiveStream stream) { incoming.add(stream); }
                @Override public void onError(Throwable error) { throw new AssertionError(error); }
                @Override public void onComplete() {}
            });
        }
        Streams open() throws Exception {
            ReactiveStream local = client.open(List.of()).toCompletableFuture().get(2, TimeUnit.SECONDS);
            ReactiveStream remote = incoming.poll(2, TimeUnit.SECONDS);
            assertNotNull(remote, "Peer did not receive the real stream OPEN");
            return new Streams(local, remote);
        }
        void close() throws Exception { client.close("test complete").toCompletableFuture().get(2, TimeUnit.SECONDS); }
    }

    private static final class Messages implements Flow.Subscriber<StreamMessage> {
        final BlockingQueue<byte[]> items = new LinkedBlockingQueue<>();
        final CompletableFuture<Void> ended = new CompletableFuture<>();
        @Override public void onSubscribe(Flow.Subscription subscription) { subscription.request(4); }
        @Override public void onNext(StreamMessage message) { items.add(message.data()); }
        @Override public void onError(Throwable error) { ended.completeExceptionally(error); }
        @Override public void onComplete() { ended.complete(null); }
    }

    private static final class PausingTransport implements ReactiveTransport {
        final ReactiveTransport delegate;
        final AtomicBoolean pauseNext = new AtomicBoolean();
        volatile CompletableFuture<Void> entered, held;
        volatile TransportLane heldLane;
        volatile byte[] heldFrame;
        volatile boolean discard;
        volatile int discarded;
        PausingTransport(ReactiveTransport delegate) { this.delegate = delegate; }
        @Override public String id() { return delegate.id(); }
        void pauseNextWrite() { entered = new CompletableFuture<>(); held = new CompletableFuture<>(); pauseNext.set(true); }
        void resumeWrite() {
            heldLane.write(heldFrame).whenComplete((ignored, error) -> {
                if (error == null) held.complete(null); else held.completeExceptionally(error);
            });
        }
        @Override public CompletionStage<TransportConnection> connect() {
            return delegate.connect().thenApply(connection -> new TransportConnection() {
                @Override public TransportDescription description() { return connection.description(); }
                @Override public boolean supportsLane(LaneRequirements requirements) { return connection.supportsLane(requirements); }
                @Override public CompletionStage<TransportLane> openLane(LaneRequirements requirements) {
                    return connection.openLane(requirements).thenApply(lane -> new TransportLane() {
                        @Override public String id() { return lane.id(); }
                        @Override public int maxFrameBytes() { return lane.maxFrameBytes(); }
                        @Override public Flow.Publisher<byte[]> incoming() { return lane.incoming(); }
                        @Override public CompletionStage<Void> write(byte[] frame) {
                            if (discard) {
                                discarded++;
                                return CompletableFuture.completedFuture(null);
                            }
                            if ("reliable".equals(requirements.reliability()) && pauseNext.compareAndSet(true, false)) {
                                heldLane = lane; heldFrame = frame.clone(); entered.complete(null); return held;
                            }
                            return lane.write(frame);
                        }
                        @Override public CompletionStage<Void> close(String reason) { return lane.close(reason); }
                    });
                }
                @Override public CompletionStage<TransportCloseEvent> closed() { return connection.closed(); }
                @Override public CompletionStage<Void> close(Integer code, String reason) { return connection.close(code, reason); }
            });
        }
    }
}
