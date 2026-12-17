package com.byeolnaerim.prp.webtransport.kwik;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.Executor;
import java.util.function.Consumer;
import tech.kwik.core.stream.ReadableStream;

/** Incremental CONNECT data after Flupke has consumed HEADERS. Capsules can span DATA frames. */
final class KwikConnectReader implements Runnable {
    private final ReadableStream source;
    private final Executor executor;
    private final Consumer<Boolean> close;
    private final Header frame = new Header();
    private final Header capsule = new Header();
    private byte[] reason;
    private boolean finished;

    KwikConnectReader(ReadableStream source, Executor executor, Consumer<Boolean> close) {
        this.source = source;
        this.executor = executor;
        this.close = close;
    }

    void start() { source.whenReadable(executor, this); }

    @Override public void run() {
        boolean malformed = false;
        try {
            byte[] data = new byte[4096];
            for (int turn = 0; turn < 16; turn++) {
                int n = source.poll(data);
                if (n < 0) {
                    close.accept(capsule.type == KwikWebTransportProtocol.WT_CLOSE_SESSION && !finished);
                    return;
                }
                if (n == 0) break;
                for (int i = 0; i < n; i++) {
                    int b = data[i] & 255;
                    if (frame.remaining == 0) {
                        if (frame.header(b) && frame.type != 0 && (frame.type <= 9 || frame.type == 13)) {
                            close.accept(false);
                            return;
                        }
                        continue;
                    }
                    frame.remaining--;
                    if (frame.type != 0) continue; // Skip extension frames without buffering their payloads.
                    if (finished) { malformed = true; break; }
                    if (capsule.remaining == 0) {
                        if (!capsule.header(b)) continue;
                        if (capsule.type == KwikWebTransportProtocol.WT_CLOSE_SESSION) {
                            if (capsule.remaining < 4 || capsule.remaining > 1028) { malformed = true; break; }
                            reason = new byte[(int) capsule.remaining];
                        } else if (capsule.remaining > KwikWebTransportSession.MAX_CAPSULE_BYTES) {
                            close.accept(false);
                            return;
                        }
                    } else {
                        if (reason != null) reason[reason.length - (int) capsule.remaining] = data[i];
                        if (--capsule.remaining == 0 && reason != null) {
                            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(reason, 4, reason.length - 4));
                            finished = true;
                        }
                    }
                }
                if (finished || malformed) {
                    close.accept(malformed || frame.remaining != 0);
                    return;
                }
            }
            start();
        } catch (java.nio.charset.CharacterCodingException invalid) {
            close.accept(true);
        } catch (Exception ended) {
            close.accept(false);
        }
    }

    private static final class Header {
        long type = -1, remaining, value;
        int pending;
        boolean length;

        boolean header(int next) {
            if (pending == 0) {
                pending = 1 << (next >>> 6);
                value = next & 63;
            } else value = (value << 8) | next;
            if (--pending > 0) return false;
            if (length) remaining = value;
            else type = value;
            length = !length;
            return !length;
        }
    }
}
