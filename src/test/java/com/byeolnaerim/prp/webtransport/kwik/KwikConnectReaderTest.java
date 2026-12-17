package com.byeolnaerim.prp.webtransport.kwik;

import static org.junit.jupiter.api.Assertions.*;

import java.io.ByteArrayOutputStream;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import org.junit.jupiter.api.Test;
import tech.kwik.core.stream.ReadableStream;

class KwikConnectReaderTest {
    private final ArrayDeque<Runnable> callbacks = new ArrayDeque<>();
    private final ArrayList<Boolean> result = new ArrayList<>();
    private int next = -1;
    private Runnable wake;

    private final ReadableStream input = new ReadableStream() {
        @Override public void whenReadable(Executor executor, Runnable continuation) {
            assertNull(wake);
            wake = () -> executor.execute(continuation);
        }

        @Override public int poll(byte[] buffer) {
            if (next < 0) return 0;
            buffer[0] = (byte) next;
            next = -1;
            return 1;
        }
    };

    private void feed(byte[] data) {
        for (byte value : data) {
            next = value & 255;
            wake.run();
            wake = null;
            callbacks.remove().run();
        }
    }

    private byte[] closeHeader(int length) throws Exception {
        var bytes = new ByteArrayOutputStream();
        KwikWebTransportProtocol.writeVarInt(bytes, KwikWebTransportProtocol.WT_CLOSE_SESSION);
        KwikWebTransportProtocol.writeVarInt(bytes, length);
        return bytes.toByteArray();
    }

    @Test void closeCapsuleSpansDataAndUnknownFrames() throws Exception {
        new KwikConnectReader(input, callbacks::add, result::add).start();
        byte[] header = closeHeader(6);
        feed(new byte[]{0, (byte) header.length});
        feed(header);
        feed(new byte[]{33, 1, 0, 0, 6, 0, 0, 0, 0, (byte) 0xc3});
        assertTrue(result.isEmpty());
        feed(new byte[]{(byte) 0xa9});
        assertEquals(List.of(false), result);
        assertNull(wake);
    }

    @Test void malformedUtf8AndOversizedCloseAreRejected() throws Exception {
        for (int size : new int[]{5, 1029}) {
            result.clear();
            new KwikConnectReader(input, callbacks::add, result::add).start();
            var header = closeHeader(size);
            feed(new byte[]{0, (byte) (header.length + 5)});
            feed(header);
            if (size == 5) feed(new byte[]{0, 0, 0, 0, (byte) 0xff});
            assertEquals(List.of(true), result);
            assertNull(wake);
        }
    }
}
