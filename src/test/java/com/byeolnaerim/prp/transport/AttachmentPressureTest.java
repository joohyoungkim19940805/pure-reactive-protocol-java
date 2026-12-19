package com.byeolnaerim.prp.transport;

import com.byeolnaerim.prp.internal.BoundedPublisher;
import java.nio.ByteBuffer;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class AttachmentPressureTest {
    private static final LaneRequirements LANE = LaneRequirements.reliableOrdered(1024);

    private static final class Peer implements WebTransportTransport.Endpoint {
        final BoundedPublisher<byte[]> bytes = new BoundedPublisher<>(16);
        final BlockingQueue<byte[]> writes = new LinkedBlockingQueue<>();
        final CompletableFuture<Void> stuck = new CompletableFuture<>();
        volatile boolean block;
        @Override public Flow.Publisher<byte[]> incoming() { return bytes; }
        @Override public CompletionStage<Void> write(byte[] frame) {
            writes.add(frame);
            return block ? stuck : CompletableFuture.completedFuture(null);
        }
        @Override public CompletionStage<Void> close(String reason) {
            bytes.complete();
            return CompletableFuture.completedFuture(null);
        }

        ResumableTransport.Probes start(ResumableTransport.Registry registry) throws Exception {
            var accept = registry.accept(WebTransportTransport.from(this), "test");
            assertTrue(bytes.emit(ByteBuffer.allocate(9).putInt(5).putInt(0x50525331).put((byte) 1).array()));
            var link = (ResumableTransport.Probes) accept.toCompletableFuture().get(2, TimeUnit.SECONDS)
                .orElseThrow().connect().toCompletableFuture().get();
            assertEquals(2, writes.remove()[8]);
            link.enableProbes();
            return link;
        }

        void send(int first, int count) {
            var chunk = ByteBuffer.allocate(21 * count);
            for (int i = first; i < first + count; i++)
                chunk.putInt(17).putInt(0x50525331).put((byte) 6).putLong(i).putInt(i);
            assertTrue(bytes.emit(chunk.array()));
        }

        long receipt() throws Exception {
            var frame = writes.poll(2, TimeUnit.SECONDS);
            assertNotNull(frame);
            assertEquals(7, frame[8]);
            return ByteBuffer.wrap(frame).getLong(9);
        }
    }

    private static BlockingQueue<byte[]> collect(Flow.Publisher<byte[]> input) {
        var result = new LinkedBlockingQueue<byte[]>();
        input.subscribe(new Flow.Subscriber<>() {
            public void onSubscribe(Flow.Subscription s) { s.request(Long.MAX_VALUE); }
            public void onNext(byte[] value) { result.add(value); }
            public void onComplete() {}
            public void onError(Throwable error) { fail(error); }
        });
        return result;
    }

    @Test void stopsAtQueueCapacityAndResumesWithNoEarlyReceipt() throws Exception {
        try (var registry = new ResumableTransport.Registry(1, ResumableTransport.Limits.DEFAULT)) {
            var peer = new Peer();
            var link = peer.start(registry);
            peer.send(1, 80);
            long position = 0;
            while (position < 64) position = peer.receipt();
            assertEquals(64, position);
            assertNull(peer.writes.poll(100, TimeUnit.MILLISECONDS));
            assertFalse(link.closed().toCompletableFuture().isDone());
            var input = collect(link.openLane(LANE).toCompletableFuture().get().incoming());
            for (int i = 1; i <= 80; i++) assertEquals(i, ByteBuffer.wrap(input.poll(2, TimeUnit.SECONDS)).getInt());
            while (position < 80) position = peer.receipt();
            assertEquals(80, position);
            assertTrue(input.isEmpty());
        }
    }

    @Test void coalescedWebTransportFramesDrainAcrossThePhysicalQueueLimit() throws Exception {
        var peer = new Peer();
        var connection = WebTransportTransport.from(peer).connect().toCompletableFuture().get();
        var lane = connection.openLane(LANE).toCompletableFuture().get();
        peer.send(1, 600);
        peer.bytes.complete();
        var input = collect(lane.incoming());
        for (int i = 1; i <= 600; i++)
            assertEquals(i, ByteBuffer.wrap(input.poll(2, TimeUnit.SECONDS)).getInt(13));
        assertTrue(input.isEmpty());
        connection.closed().toCompletableFuture().get(2, TimeUnit.SECONDS);
    }

    @Test void inboundDataCannotMaskAWriterThatNeverCompletes() throws Exception {
        try (var registry = new ResumableTransport.Registry(1, ResumableTransport.Limits.DEFAULT)) {
            var peer = new Peer();
            var link = peer.start(registry);
            var events = new LinkedBlockingQueue<Boolean>();
            link.listen(events::add);
            peer.block = true;
            peer.send(1, 1);
            assertEquals(1, peer.receipt());
            Thread.sleep(300);
            peer.send(2, 1);
            link.checkLiveness(50, 250);
            assertEquals(true, events.poll(1, TimeUnit.SECONDS));
            peer.stuck.complete(null);
            assertNull(events.poll(100, TimeUnit.MILLISECONDS));
        }
    }
}
