package tech.kwik.core.stream;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.mock;

import java.io.IOException;
import java.util.ArrayDeque;
import org.junit.jupiter.api.Test;
import tech.kwik.core.frame.StreamFrame;
import tech.kwik.core.log.NullLogger;

class StreamReadinessTest {
    private final StreamInputStreamImpl stream;

    StreamReadinessTest() {
        var budget = new ConnectionMemoryBudget();
        budget.setConnectionBufferSize(65536);
        stream = new StreamInputStreamImpl(mock(QuicStreamImpl.class), 4096, budget, new NullLogger());
    }

    private final ArrayDeque<Runnable> callbacks = new ArrayDeque<>();

    @Test void waitsForContiguousDataThenReportsFinEvenIfAlreadyBuffered() throws Exception {
        byte[] data = new byte[2];
        assertEquals(0, stream.poll(data));
        stream.whenReadable(callbacks::add, () -> {});
        stream.addDataFrom(new StreamFrame(0, 1L, new byte[]{2}, true));
        assertTrue(callbacks.isEmpty());
        stream.addDataFrom(new StreamFrame(0, 0L, new byte[]{1}, false));
        assertEquals(1, callbacks.size());
        callbacks.remove().run();
        assertEquals(2, stream.poll(data));
        assertArrayEquals(new byte[]{1, 2}, data);
        stream.whenReadable(callbacks::add, () -> {});
        callbacks.remove().run();
        assertEquals(-1, stream.poll(data));
    }

    @Test void abortWakesReaderExactlyOnce() {
        stream.whenReadable(callbacks::add, () -> {});
        stream.abort();
        stream.abort();
        assertEquals(1, callbacks.size());
        assertThrows(IOException.class, () -> stream.poll(new byte[1]));
    }
}
