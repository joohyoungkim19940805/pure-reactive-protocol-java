package com.byeolnaerim.prp.webtransport.kwik;

import com.byeolnaerim.prp.webtransport.WebTransportHandler;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.PipedInputStream;
import java.io.PipedOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import tech.kwik.core.QuicStream;
import tech.kwik.flupke.HttpStream;

import static com.byeolnaerim.prp.webtransport.kwik.KwikWebTransportProtocol.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class KwikWebTransportTerminationTest {
    @Test
    void invalidResetLeavesTheStreamAvailableForAValidReset() {
        QuicStream quic = mock(QuicStream.class);
        Runnable removed = mock(Runnable.class);
        Runnable closed = mock(Runnable.class);
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var stream = new KwikWebTransportStream(quic, InputStream.nullInputStream(), true, executor, removed);
            stream.onClose(closed);
            assertThrows(IllegalArgumentException.class, () -> stream.reset(-1));
            assertThrows(IllegalArgumentException.class, () -> stream.reset(0x1_0000_0000L));
            verifyNoInteractions(quic, removed, closed);
            stream.reset(0xffff_ffffL);
            stream.reset(1);
            stream.close();
            verify(quic).abortReading(toHttp3Error(0xffff_ffffL));
            verify(quic).resetStreamAt(toHttp3Error(0xffff_ffffL), 0L);
            verify(removed).run();
            verify(closed).run();
        }
    }

    private final WebTransportHandler handler = mock(WebTransportHandler.class);
    private final HttpStream connect = mock(HttpStream.class);
    private final KwikHttp3ServerConnection connection = mock(KwikHttp3ServerConnection.class);
    private final Runnable removed = mock(Runnable.class);

    private KwikWebTransportSession session(InputStream input, ExecutorService executor) {
        when(connect.getInputStream()).thenReturn(input);
        when(connect.getOutputStream()).thenReturn(OutputStream.nullOutputStream());
        return new KwikWebTransportSession(0, "/", "", "", Map.of(), handler, connect, connection, executor, 1, 1, removed);
    }

    private static byte[] capsule(byte[] payload) throws Exception {
        var wire = new ByteArrayOutputStream();
        writeVarInt(wire, WT_CLOSE_SESSION);
        writeVarInt(wire, payload.length);
        wire.write(payload);
        return wire.toByteArray();
    }

    @Test
    void closeCapsuleReleasesTheSessionAndItsStreamsBeforeConnectFin() throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
             var input = new PipedInputStream(4096); var peer = new PipedOutputStream(input)) {
            var session = session(input, executor);
            var quic = mock(QuicStream.class);
            session.accept(new KwikIncomingWebTransportStream(0, quic, InputStream.nullInputStream(), true));
            var monitor = executor.submit(session::monitorConnectStream);
            peer.write(new byte[] { 1, 1, 9 }); // Unknown capsule before the close.
            byte[] reason = "가".repeat(341).concat("!").getBytes(StandardCharsets.UTF_8);
            assertEquals(1024, reason.length);
            var payload = new ByteArrayOutputStream();
            payload.write(new byte[] { -1, -1, -1, -1 });
            payload.write(reason);
            peer.write(capsule(payload.toByteArray()));
            peer.flush();
            monitor.get(3, TimeUnit.SECONDS);
            assertFalse(session.isOpen());
            verify(connect, never()).resetStream(anyLong());
            verify(connect).abortReading(WT_SESSION_GONE);
            verify(quic).abortReading(WT_SESSION_GONE);
            verify(quic).resetStreamAt(WT_SESSION_GONE, 0L);
            assertThrows(CompletionException.class, () -> session.sendDatagram(new byte[1]).toCompletableFuture().join());
            var lateStream = mock(QuicStream.class);
            session.accept(new KwikIncomingWebTransportStream(0, lateStream, InputStream.nullInputStream(), true));
            verify(lateStream).resetStream(anyLong());
            verifyNoInteractions(connection);
            session.close();
            verify(removed).run();
            verify(handler).onSessionClosed(session);
        }
    }

    @Test
    void closeDuringRegistrationRejectsTheIncomingStreamInBothDirections() throws Exception {
        for (boolean bidirectional : new boolean[] {true, false}) {
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var session = session(InputStream.nullInputStream(), executor);
                var quic = mock(QuicStream.class);
                var entered = new CountDownLatch(1);
                var resume = new CountDownLatch(1);
                when(quic.getStreamId()).thenAnswer(call -> {
                    entered.countDown();
                    assertTrue(resume.await(3, TimeUnit.SECONDS));
                    return bidirectional ? 4 : 2;
                });
                var registration = executor.submit(() -> session.accept(
                    new KwikIncomingWebTransportStream(0, quic, InputStream.nullInputStream(), bidirectional)));
                try {
                    assertTrue(entered.await(3, TimeUnit.SECONDS));
                    session.close();
                } finally {
                    resume.countDown();
                }
                registration.get(3, TimeUnit.SECONDS);
                verify(quic).abortReading(toHttp3Error(1));
                verify(quic, times(bidirectional ? 1 : 0)).resetStream(toHttp3Error(1));
                verify(handler, never()).onIncomingStream(any(), any());
                verify(handler).onSessionClosed(session);
            }
        }
    }

    @Test
    void malformedCloseResetsOnlyTheConnectStreamWithMessageError() throws Exception {
        byte[] incomplete = capsule(new byte[5]);
        byte[] trailing = java.util.Arrays.copyOf(capsule(new byte[4]), capsule(new byte[4]).length + 1);
        for (byte[] wire : new byte[][] {
            capsule(new byte[3]), capsule(new byte[1029]), capsule(new byte[] {0, 0, 0, 0, (byte) 0xff}),
            java.util.Arrays.copyOf(incomplete, incomplete.length - 1), trailing
        }) {
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var session = session(new ByteArrayInputStream(wire), executor);
                session.monitorConnectStream();
                verify(connect).resetStream(H3_MESSAGE_ERROR);
                verify(connect).abortReading(H3_MESSAGE_ERROR);
                verify(handler).onSessionClosed(session);
                verify(removed).run();
                verifyNoInteractions(connection);
                clearInvocations(connect, handler, removed);
            }
        }
    }

    @Test
    void cleanConnectFinAndAnEmptyCloseReasonBothCloseNormally() throws Exception {
        for (byte[] wire : new byte[][] {new byte[0], capsule(new byte[4])}) {
            try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
                var session = session(new ByteArrayInputStream(wire), executor);
                session.monitorConnectStream();
                verify(connect, never()).resetStream(anyLong());
                verify(handler).onSessionClosed(session);
                verify(removed).run();
                clearInvocations(connect, handler, removed);
            }
        }
    }
}
