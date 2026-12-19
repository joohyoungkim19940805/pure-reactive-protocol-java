package com.byeolnaerim.prp.webtransport;

import com.byeolnaerim.prp.webtransport.kwik.KwikWebTransportServer;
import java.net.DatagramSocket;
import java.net.SocketException;
import java.security.KeyStore;
import java.time.Duration;
import java.util.Collection;

/**
 * Runtime-neutral lifecycle contract for a server-side WebTransport carrier.
 *
 * <p>The default implementation is 100% Java and uses Kwik for QUIC plus Flupke for HTTP/3.
 * Applications do not need to depend on implementation packages.</p>
 */
public interface WebTransportServer extends AutoCloseable {
    /** Creates a builder for the default Java WebTransport server implementation. */
    static Builder builder() {
        return KwikWebTransportServer.builder();
    }

    /** Starts listening. Calling this while already running is a no-op. */
    void start();

    boolean isRunning();

    String host();

    /** Actual bound port after startup, configured port before startup. */
    int port();

    /** Stops listening and closes active sessions. */
    @Override
    void close();

    @FunctionalInterface
    interface DatagramSocketFactory {
        DatagramSocket create() throws SocketException;
    }

    interface Builder {
        /** Supply a fresh unbound UDP socket on each start. The server binds and closes it. */
        default Builder datagramSocketFactory(DatagramSocketFactory factory) {
            throw new UnsupportedOperationException("Custom UDP sockets are unavailable.");
        }

        Builder bind(String host, int port);

        /** Configures a private-key entry used for QUIC TLS. */
        Builder tls(KeyStore keyStore, String certificateAlias, char[] privateKeyPassword);

        /** Empty collection or "*" allows every origin. Otherwise matching is exact. */
        Builder allowedOrigins(Collection<String> origins);

        /** Registers an exact WebTransport request path such as /prp/native. */
        Builder route(String path, WebTransportHandler handler);

        Builder idleTimeout(Duration timeout);

        /** Opt in only for dedicated WebTransport origins with no other HTTP/3 traffic or pooling.
         * Retire an empty connection one second after its session ends. Disabled by default. */
        default Builder dedicatedConnections(boolean enabled) {
            if (enabled) throw new UnsupportedOperationException("Dedicated WebTransport connections are unavailable.");
            return this;
        }

        Builder maxConnectionBufferBytes(long bytes);

        Builder maxStreamBufferBytes(long bytes);

        /**
         * Maximum sessions accepted on one HTTP/3 connection. The bundled implementation accepts
         * one session per connection. Pooling requires session-level WebTransport flow control.
         */
        Builder maxSessionsPerConnection(int count);

        Builder maxBidirectionalStreamsPerSession(int count);

        Builder maxUnidirectionalStreamsPerSession(int count);

        /** Maximum number of early data streams retained before their CONNECT session is known. */
        Builder maxBufferedStreamsPerConnection(int count);

        WebTransportServer build();
    }
}
