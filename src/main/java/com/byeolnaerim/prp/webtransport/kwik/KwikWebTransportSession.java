package com.byeolnaerim.prp.webtransport.kwik;

import com.byeolnaerim.prp.webtransport.WebTransportHandler;
import com.byeolnaerim.prp.webtransport.WebTransportSession;
import java.io.BufferedInputStream;
import java.io.FilterInputStream;
import java.io.InputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import tech.kwik.flupke.HttpStream;

final class KwikWebTransportSession implements WebTransportSession {
    static final long MAX_CAPSULE_BYTES = 1024 * 1024L;

    private final long sessionId;
    private final String path;
    private final String origin;
    private final String authority;
    private final Map<String, List<String>> requestHeaders;
    private final WebTransportHandler handler;
    private final HttpStream connectStream;
    private final KwikHttp3ServerConnection connection;
    private final ExecutorService executor;
    private final int maxBidiStreams;
    private final int maxUniStreams;
    private final boolean reliableReset;
    private final Runnable removeCallback;
    private final Object streamLock = new Object();
    private final Map<Long, KwikWebTransportStream> bidiStreams = new HashMap<>();
    private final Map<Long, KwikWebTransportStream> uniStreams = new HashMap<>();
    private final CopyOnWriteArrayList<Consumer<byte[]>> datagramHandlers = new CopyOnWriteArrayList<>();
    private final AtomicBoolean open = new AtomicBoolean(true);
    private final AtomicBoolean closedCallbackSent = new AtomicBoolean();

    KwikWebTransportSession(
        long sessionId,
        String path,
        String origin,
        String authority,
        Map<String, List<String>> requestHeaders,
        WebTransportHandler handler,
        HttpStream connectStream,
        KwikHttp3ServerConnection connection,
        ExecutorService executor,
        int maxBidiStreams,
        int maxUniStreams,
        boolean reliableReset,
        Runnable removeCallback
    ) {
        this.sessionId = sessionId;
        this.path = path;
        this.origin = origin;
        this.authority = authority;
        this.requestHeaders = immutableHeaders(requestHeaders);
        this.handler = Objects.requireNonNull(handler, "handler");
        this.connectStream = Objects.requireNonNull(connectStream, "connectStream");
        this.connection = Objects.requireNonNull(connection, "connection");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.maxBidiStreams = maxBidiStreams;
        this.maxUniStreams = maxUniStreams;
        this.reliableReset = reliableReset;
        this.removeCallback = removeCallback;
    }

    @Override public long getSessionStreamId() { return sessionId; }
    @Override public String path() { return path; }
    @Override public String origin() { return origin; }
    @Override public String authority() { return authority; }
    @Override public Map<String, List<String>> requestHeaders() { return requestHeaders; }
    @Override public boolean isOpen() { return open.get(); }

    @Override
    public boolean supportsDatagrams() {
        return connection.canSendWebTransportDatagrams();
    }

    @Override
    public int maxDatagramSize() {
        return supportsDatagrams() ? connection.maxWebTransportDatagramPayload(sessionId) : 0;
    }

    @Override
    public AutoCloseable onDatagram(Consumer<byte[]> handler) {
        Objects.requireNonNull(handler, "handler");
        datagramHandlers.add(handler);
        return () -> datagramHandlers.remove(handler);
    }

    @Override
    public CompletionStage<Void> sendDatagram(byte[] data) {
        if (data == null) return CompletableFuture.failedFuture(new NullPointerException("data"));
        if (!open.get() || !supportsDatagrams()) return CompletableFuture.failedFuture(new IllegalStateException("WebTransport datagrams are unavailable."));
        if (data.length > maxDatagramSize()) return CompletableFuture.failedFuture(new IllegalArgumentException("WebTransport datagram exceeds " + maxDatagramSize() + " bytes."));
        try {
            connection.sendWebTransportDatagram(sessionId, data.clone());
            return CompletableFuture.completedFuture(null);
        } catch (Throwable error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    void acceptDatagram(byte[] payload) {
        if (!open.get() || !supportsDatagrams()) return;
        byte[] snapshot = payload.clone();
        for (Consumer<byte[]> consumer : datagramHandlers) {
            try { consumer.accept(snapshot.clone()); } catch (Throwable ignored) { }
        }
    }

    void accept(KwikIncomingWebTransportStream incoming) {
        long id = incoming.quicStream().getStreamId();
        Map<Long, KwikWebTransportStream> streams = incoming.bidirectional() ? bidiStreams : uniStreams;
        int limit = incoming.bidirectional() ? maxBidiStreams : maxUniStreams;
        KwikWebTransportStream stream;
        synchronized (streamLock) {
            if (open.get() && streams.size() < limit && !streams.containsKey(id)) {
                stream = new KwikWebTransportStream(incoming.quicStream(), incoming.input(), incoming.bidirectional(), reliableReset, executor,
                    () -> { synchronized (streamLock) { streams.remove(id); } });
                streams.put(id, stream);
            } else {
                stream = null;
            }
        }
        if (stream == null) {
            reject(incoming);
            return;
        }
        executor.execute(() -> {
            try {
                if (open.get()) handler.onIncomingStream(this, stream);
                else stream.close();
            } catch (Throwable error) {
                stream.reset(1);
            }
        });
    }

    void peerClosed(boolean malformed) { close(true, malformed); }

    void monitorConnectStream() {
        boolean malformedClose = false;
        try {
            // Flupke 0.9.4 sign-extends HttpStream payload bytes in its single-byte read.
            // Capsule varints can start with 0x80..0xff; only an actual EOF ends CONNECT.
            InputStream input = unsigned(connectStream.getInputStream());
            while (open.get()) {
                KwikWebTransportProtocol.VarInt type;
                try { type = KwikWebTransportProtocol.readVarInt(input); }
                catch (java.io.EOFException end) { break; }
                if (type.value() == KwikWebTransportProtocol.WT_CLOSE_SESSION) {
                    malformedClose = !readCloseCapsule(input);
                    break;
                }
                KwikWebTransportProtocol.VarInt length = KwikWebTransportProtocol.readVarInt(input);
                if (length.value() > MAX_CAPSULE_BYTES || length.value() > Integer.MAX_VALUE) throw new IllegalStateException("WebTransport CONNECT capsule is too large.");
                byte[] payload = input.readNBytes((int) length.value());
                if (payload.length != (int) length.value()) break;
                // RFC HTTP Datagrams require no context-registration capsule. Unknown capsules are ignored.
            }
        } catch (Throwable ignored) {
        } finally {
            close(true, malformedClose);
        }
    }

    private static boolean readCloseCapsule(InputStream input) {
        try {
            long length = KwikWebTransportProtocol.readVarInt(input).value();
            if (length < Integer.BYTES || length > Integer.BYTES + 1024) return false;
            byte[] payload = input.readNBytes((int) length);
            if (payload.length != length) return false;
            StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(payload, Integer.BYTES, payload.length - Integer.BYTES));
            return input.available() == 0;
        } catch (IOException invalid) {
            return false;
        }
    }

    static InputStream unsigned(InputStream source) {
        // Read unsigned bytes through Flupke's bulk API. Its available() may block waiting
        // for another HTTP/3 DATA frame, so only expose bytes we have already received.
        return new BufferedInputStream(new FilterInputStream(source) {
            @Override public int available() { return 0; }
        });
    }

    @Override public void close() { close(true, false); }
    void abortBeforeEstablished() { close(false, false); }

    private void close(boolean notify, boolean malformedConnect) {
        List<KwikWebTransportStream> active;
        synchronized (streamLock) {
            if (!open.compareAndSet(true, false)) return;
            active = new ArrayList<>(bidiStreams.values());
            active.addAll(uniStreams.values());
            bidiStreams.clear();
            uniStreams.clear();
        }
        datagramHandlers.clear();
        for (KwikWebTransportStream stream : active) stream.terminateWithSessionGone();
        try {
            if (malformedConnect) connectStream.resetStream(KwikWebTransportProtocol.H3_MESSAGE_ERROR);
            else connectStream.getOutputStream().close();
        } catch (Throwable ignored) { }
        try {
            connectStream.abortReading(malformedConnect ? KwikWebTransportProtocol.H3_MESSAGE_ERROR : KwikWebTransportProtocol.WT_SESSION_GONE);
        } catch (Throwable ignored) { }
        if (notify) try { removeCallback.run(); } catch (Throwable ignored) { }
        if (notify && closedCallbackSent.compareAndSet(false, true)) {
            try { handler.onSessionClosed(this); } catch (Throwable ignored) { }
        }
    }

    private static void reject(KwikIncomingWebTransportStream incoming) {
        long errorCode = KwikWebTransportProtocol.toHttp3Error(1);
        incoming.quicStream().abortReading(errorCode);
        if (incoming.bidirectional()) incoming.quicStream().resetStream(errorCode);
    }

    private static Map<String, List<String>> immutableHeaders(Map<String, List<String>> source) {
        LinkedHashMap<String, List<String>> copy = new LinkedHashMap<>();
        source.forEach((key, value) -> copy.put(key, List.copyOf(value)));
        return Map.copyOf(copy);
    }
}
