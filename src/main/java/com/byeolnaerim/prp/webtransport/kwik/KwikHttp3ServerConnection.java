package com.byeolnaerim.prp.webtransport.kwik;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PushbackInputStream;
import java.util.concurrent.ExecutorService;
import java.util.function.Consumer;
import tech.kwik.core.QuicConnection;
import tech.kwik.core.QuicStream;
import tech.kwik.flupke.HttpStream;
import tech.kwik.flupke.server.Http3ServerExtensionFactory;
import tech.kwik.flupke.server.HttpRequestHandler;
import tech.kwik.flupke.server.impl.Http3ServerConnectionImpl;
import java.util.Map;

/** HTTP/3 connection that recognizes current WebTransport stream association headers before normal H3 dispatch. */
final class KwikHttp3ServerConnection extends Http3ServerConnectionImpl {
    private volatile Consumer<KwikIncomingWebTransportStream> webTransportStreamHandler;
    private final ExecutorService callbackExecutor;
    private final Map<Long, tech.kwik.core.stream.ReadableStream> requests = new java.util.concurrent.ConcurrentHashMap<>();

    tech.kwik.core.stream.ReadableStream connectInput(long streamId) {
        return requests.get(streamId);
    }

    KwikHttp3ServerConnection(
        QuicConnection quicConnection,
        HttpRequestHandler requestHandler,
        long maxHeaderSize,
        long maxDataSize,
        ExecutorService executor,
        Map<String, Http3ServerExtensionFactory> extensions
    ) {
        super(quicConnection, requestHandler, maxHeaderSize, maxDataSize, executor, extensions);
        this.callbackExecutor = executor;
    }

    void webTransportStreamHandler(Consumer<KwikIncomingWebTransportStream> handler) {
        this.webTransportStreamHandler = handler;
    }

    void webTransportDatagramHandler(Consumer<byte[]> handler) {
        quicConnection.setDatagramHandler(handler, callbackExecutor);
    }

    boolean canSendWebTransportDatagrams() {
        return quicConnection.canSendDatagram() && quicConnection.canReceiveDatagram();
    }

    int maxWebTransportDatagramPayload(long sessionId) {
        long quarterStreamId = sessionId / 4L;
        return Math.max(0, quicConnection.maxDatagramDataSize() - KwikWebTransportProtocol.varIntLength(quarterStreamId));
    }

    void sendWebTransportDatagram(long sessionId, byte[] payload) {
        if (!canSendWebTransportDatagrams()) throw new IllegalStateException("QUIC datagrams are unavailable on this connection.");
        if (payload == null) throw new NullPointerException("payload");
        long quarterStreamId = sessionId / 4L;
        int maxPayload = maxWebTransportDatagramPayload(sessionId);
        if (payload.length > maxPayload) throw new IllegalArgumentException("WebTransport datagram exceeds " + maxPayload + " bytes.");
        try {
            ByteArrayOutputStream output = new ByteArrayOutputStream(KwikWebTransportProtocol.varIntLength(quarterStreamId) + payload.length);
            KwikWebTransportProtocol.writeVarInt(output, quarterStreamId);
            output.write(payload);
            quicConnection.sendDatagram(output.toByteArray());
        } catch (IOException impossible) {
            throw new IllegalStateException(impossible);
        }
    }


    @Override
    protected void handleBidirectionalStream(QuicStream stream) {
        associate(stream, true);
    }

    @Override
    protected void handleUnidirectionalStream(QuicStream stream) {
        associate(stream, false);
    }

    private void associate(QuicStream stream, boolean bidi) {
        var handler = webTransportStreamHandler;
        if (handler == null) {
            if (bidi) super.handleBidirectionalStream(stream);
            else super.handleUnidirectionalStream(stream);
            return;
        }
        var input = stream.getInputStream();
        long signal = bidi ? KwikWebTransportProtocol.BIDIRECTIONAL_STREAM_SIGNAL
                           : KwikWebTransportProtocol.UNIDIRECTIONAL_STREAM_TYPE;
        var pushed = new PushbackInputStream(input, 16);
        if (input instanceof tech.kwik.core.stream.ReadableStream source) {
            // Read only the two association varints. A peer sending a partial header
            // must not hold a worker, and the first payload byte stays in the QUIC buffer.
            Runnable readHeader = new Runnable() {
                final byte[] one = new byte[1];
                final byte[] header = new byte[16];
                int count, remaining;
                long value;
                boolean first = true;
                @Override public void run() {
                    try {
                        while (true) {
                            int n = source.poll(one);
                            if (n == 0) { source.whenReadable(callbackExecutor, this); return; }
                            if (n < 0) throw new java.io.EOFException();
                            int next = one[0] & 255;
                            header[count++] = one[0];
                            if (remaining == 0) {
                                remaining = 1 << (next >>> 6);
                                value = next & 63;
                            } else value = (value << 8) | next;
                            if (--remaining != 0) continue;
                            if (!first) {
                                acceptStream(handler, stream, pushed, bidi, value);
                                return;
                            }
                            if (value != signal) {
                                pushed.unread(header, 0, count);
                                httpStream(stream, pushed, bidi, source);
                                return;
                            }
                            first = false;
                        }
                    } catch (Throwable error) { rejectMalformed(stream, error); }
                }
            };
            source.whenReadable(callbackExecutor, readHeader);
        } else {
            // Compatibility with plain QuicStream implementations.
            try {
                var type = KwikWebTransportProtocol.readVarInt(pushed);
                if (type.value() == signal)
                    acceptStream(handler, stream, pushed, bidi, KwikWebTransportProtocol.readVarInt(pushed).value());
                else {
                    pushed.unread(type.encoded());
                    httpStream(stream, pushed, bidi, null);
                }
            } catch (Throwable error) { rejectMalformed(stream, error); }
        }
    }

    private void httpStream(QuicStream stream, PushbackInputStream input, boolean bidi,
                            tech.kwik.core.stream.ReadableStream source) {
        if (!bidi) {
            super.handleUnidirectionalStream(withInput(stream, input));
            return;
        }
        long id = stream.getStreamId();
        if (source != null) requests.put(id, source);
        try {
            super.handleBidirectionalStream(withInput(stream, new ExtensionFrameInput(input)));
        } finally { requests.remove(id); }
    }

    private void acceptStream(Consumer<KwikIncomingWebTransportStream> handler, QuicStream stream,
                              InputStream input, boolean bidi, long id) {
        if (!KwikWebTransportProtocol.isClientInitiatedBidirectionalStreamId(id)) {
            closeConnection(KwikWebTransportProtocol.H3_ID_ERROR, "Invalid WebTransport session ID");
        } else if (!peerNegotiatedSupportedWebTransport()) {
            closeConnection(KwikWebTransportProtocol.WT_REQUIREMENTS_NOT_MET, "WebTransport requirements not met");
        } else handler.accept(new KwikIncomingWebTransportStream(id, stream, input, bidi));
    }

    boolean peerSupportsRequiredTransportParameters() {
        return quicConnection.isDatagramExtensionEnabled() && quicConnection.canUseReliableStreamReset();
    }

    boolean peerSupportsLegacyTransportParameters() {
        return quicConnection.isDatagramExtensionEnabled();
    }

    void retireDedicatedConnection() {
        closeConnection(0x100L, "WebTransport session finished"); // H3_NO_ERROR
    }

    void closeWebTransportRequirementsNotMet() {
        closeConnection(KwikWebTransportProtocol.WT_REQUIREMENTS_NOT_MET, "WebTransport requirements not met");
    }

    boolean peerAdvertisedModernWebTransport() {
        return getPeerSettingsParameter(KwikWebTransportProtocol.SETTINGS_WT_ENABLED).orElse(0L) == 1L
            || getPeerSettingsParameter(KwikWebTransportProtocol.SETTINGS_WT_ENABLED_DRAFT16).orElse(0L) == 1L;
    }

    private boolean peerNegotiatedSupportedWebTransport() {
        if (getPeerSettingsParameter(KwikWebTransportProtocol.SETTINGS_H3_DATAGRAM).orElse(0L) != 1L) {
            return false;
        }

        if (peerAdvertisedModernWebTransport()) {
            return peerSupportsRequiredTransportParameters();
        }

        return (
            getPeerSettingsParameter(KwikWebTransportProtocol.SETTINGS_WEBTRANSPORT_MAX_SESSIONS_DRAFT07).orElse(0L) > 0L
                || getPeerSettingsParameter(KwikWebTransportProtocol.SETTINGS_ENABLE_WEBTRANSPORT_DRAFT02).orElse(0L) == 1L
        ) && peerSupportsLegacyTransportParameters();
    }

    private void closeConnection(long errorCode, String reason) {
        try {
            quicConnection.close(errorCode, reason);
        } catch (Throwable ignored) {
        }
    }

    private void rejectMalformed(QuicStream stream, Throwable ignored) {
        closeConnection(KwikWebTransportProtocol.H3_FRAME_ERROR, "Malformed WebTransport stream header");
    }

    /**
     * Flupke 0.9.4 HttpStreamImpl treats an unknown H3 frame as EOF. RFC 9114 section 7.2.8
     * requires unknown frames, including GREASE, to be ignored. Preserve known and reserved
     * HTTP/2 frame types so the existing HTTP/3 validator can reject illegal frame placement.
     */
    static final class ExtensionFrameInput extends InputStream {
        private final InputStream input;
        private byte[] prefix = new byte[0];
        private int prefixAt;
        private long remaining;

        ExtensionFrameInput(InputStream input) { this.input = input; }

        private boolean nextFrame() throws IOException {
            while (prefixAt >= prefix.length && remaining == 0) {
                int first = input.read();
                if (first < 0) return false;
                PushbackInputStream header = new PushbackInputStream(input, 1);
                header.unread(first);
                var type = KwikWebTransportProtocol.readVarInt(header);
                var length = KwikWebTransportProtocol.readVarInt(header);
                long id = type.value();
                if (id <= 9 || id == 13) {
                    prefix = new byte[type.encoded().length + length.encoded().length];
                    System.arraycopy(type.encoded(), 0, prefix, 0, type.encoded().length);
                    System.arraycopy(length.encoded(), 0, prefix, type.encoded().length, length.encoded().length);
                    prefixAt = 0;
                    remaining = length.value();
                    return true;
                }
                // Stream past unknown payloads without allocating from their untrusted lengths.
                input.skipNBytes(length.value());
            }
            return true;
        }

        @Override public int read() throws IOException {
            byte[] one = new byte[1];
            return read(one, 0, 1) < 0 ? -1 : Byte.toUnsignedInt(one[0]);
        }

        @Override public int read(byte[] bytes, int offset, int length) throws IOException {
            java.util.Objects.checkFromIndexSize(offset, length, bytes.length);
            if (length == 0) return 0;
            if (!nextFrame()) return -1;
            if (prefixAt < prefix.length) {
                int count = Math.min(length, prefix.length - prefixAt);
                System.arraycopy(prefix, prefixAt, bytes, offset, count);
                prefixAt += count;
                return count;
            }
            int count = input.read(bytes, offset, (int) Math.min(length, remaining));
            if (count < 0) throw new java.io.EOFException("Truncated HTTP/3 frame payload.");
            remaining -= count;
            return count;
        }

        @Override public void close() throws IOException { input.close(); }
    }

    private static QuicStream withInput(QuicStream delegate, InputStream input) {
        return new QuicStream() {
            @Override public InputStream getInputStream() { return input; }
            @Override public java.io.OutputStream getOutputStream() { return delegate.getOutputStream(); }
            @Override public int getStreamId() { return delegate.getStreamId(); }
            @Override public boolean isUnidirectional() { return delegate.isUnidirectional(); }
            @Override public boolean isClientInitiatedBidirectional() { return delegate.isClientInitiatedBidirectional(); }
            @Override public boolean isServerInitiatedBidirectional() { return delegate.isServerInitiatedBidirectional(); }
            @Override public void abortReading(long errorCode) { delegate.abortReading(errorCode); }
            @Override public void resetStream(long errorCode) { delegate.resetStream(errorCode); }
            @Override public void resetStreamAt(long errorCode, long reliableSize) { delegate.resetStreamAt(errorCode, reliableSize); }
            @Override public void resetStreamAt(long errorCode) { delegate.resetStreamAt(errorCode); }
        };
    }
}
