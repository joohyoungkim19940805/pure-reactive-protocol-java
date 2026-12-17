package tech.kwik.core.server.impl;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import tech.kwik.core.concurrent.ConnectionLoop;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.*;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.Mockito.*;

class InitialFlightTest {
    @Test void senderCannotRunBetweenBufferedClientHelloFragments() throws Exception {
        var server = mock(ServerConnectionImpl.class);
        var loop = new ConnectionLoop();
        var processed = new AtomicInteger();
        var seenAtSend = new CompletableFuture<Integer>();
        when(server.ioLoop()).thenReturn(loop);
        when(server.getInitialClientConnectionId()).thenReturn(new byte[0]);
        when(server.createParser()).thenReturn(mock(PacketParser.class));
        when(server.getPacketProcessorChain()).thenReturn((packet, meta) -> {
            if (processed.incrementAndGet() == 1)
                loop.execute(() -> seenAtSend.complete(processed.get()));
        });
        var first = mock(InitialPacket.class);
        var second = mock(InitialPacket.class);
        var metadata = new PacketMetaData(Instant.now(), new InetSocketAddress("127.0.0.1", 12345), 1, 1200);
        var proxy = new ServerConnectionThread(server, List.of(first, second), ByteBuffer.allocate(0),
                metadata, new NullLogger());
        assertEquals(2, seenAtSend.get(3, TimeUnit.SECONDS));
        verify(server, never()).abortConnection(any(Throwable.class));
        proxy.dispose();
    }
}
