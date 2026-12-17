/*
 * Copyright © 2021, 2022, 2023, 2024, 2025, 2026 Peter Doornbosch
 *
 * This file is part of Kwik, an implementation of the QUIC protocol in Java.
 *
 * Kwik is free software: you can redistribute it and/or modify it under
 * the terms of the GNU Lesser General Public License as published by the
 * Free Software Foundation, either version 3 of the License, or (at your option)
 * any later version.
 *
 * Kwik is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public License for
 * more details.
 *
 * You should have received a copy of the GNU Lesser General Public License
 * along with this program. If not, see <http://www.gnu.org/licenses/>.
 */
// Modified 2026-12-17 by PRP contributors. See third-party/kwik/NOTICE.
package tech.kwik.core.server.impl;

import tech.kwik.core.impl.TransportError;
import tech.kwik.core.log.Logger;
import tech.kwik.core.packet.*;
import tech.kwik.core.util.Bytes;

import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Serial packet processing on a shared connection loop. */
public class ServerConnectionThread implements ServerConnectionProxy {

    private final ServerConnectionImpl serverConnection;
    private final AtomicInteger pending = new AtomicInteger();
    private volatile boolean disposed;
    private DatagramFilter datagramProcessingChain;
    private final List<InitialPacket> firstInitialPackets;
    private final ByteBuffer data;
    private final PacketMetaData firstInitialPacketMetaData;
    private final Logger log;


    public ServerConnectionThread(ServerConnectionImpl serverConnection, List<InitialPacket> firstInitialPackets, ByteBuffer remainingDatagramData, PacketMetaData initialPacketMetaData, Logger log) {
        this.serverConnection = serverConnection;
        this.firstInitialPackets = firstInitialPackets != null? firstInitialPackets: List.of();
        this.data = remainingDatagramData;
        this.firstInitialPacketMetaData = initialPacketMetaData;
        this.log = log;

        serverConnection.ioLoop().execute(this::process);
    }

    @Override
    public byte[] getOriginalDestinationConnectionId() {
        return serverConnection.getOriginalDestinationConnectionId();
    }

    @Override
    public void parsePackets(int datagramNumber, Instant timeReceived, ByteBuffer data, InetSocketAddress sourceAddress) {
        if (disposed) return;
        // Loss is recoverable at the QUIC layer. Limit retained datagrams per busy peer.
        if (pending.incrementAndGet() > 1024) {
            pending.decrementAndGet();
            return;
        }
        serverConnection.ioLoop().execute(() -> {
            pending.decrementAndGet();
            if (disposed) return;
            try {
                datagramProcessingChain.processDatagram(data, new PacketMetaData(timeReceived, sourceAddress, datagramNumber, data.limit()));
            } catch (TransportError error) {
                disposed = true;
                serverConnection.connectionError(error);
            } catch (Throwable error) {
                disposed = true;
                serverConnection.abortConnection(error);
            }
        });
    }

    @Override
    public boolean isClosed() {
        return serverConnection.isClosed();
    }

    @Override
    public void closeConnection() {
        serverConnection.close();
    }

    @Override
    public void dispose() {
        disposed = true;
    }

    private void process() {
        if (disposed) return;
        try {
            for (InitialPacket firstInitialPacket : firstInitialPackets) {
                serverConnection.getPacketProcessorChain().processPacket(firstInitialPacket, firstInitialPacketMetaData);
            }

            PacketParser parser = serverConnection.createParser();
            datagramProcessingChain = wrapWithFilters(parser, serverConnection::increaseAntiAmplificationLimit, serverConnection::datagramProcessed);

            if (data.hasRemaining()) {
                // While processing the first initial packet, the anti amplification limit was already increased with the
                // total datagram size. Now the remainder of the datagram is processed, which will make the
                // AntiAmplificationTrackingFilter to count these bytes again. To compensate for this, the limit is decreased
                serverConnection.increaseAntiAmplificationLimit(-1 * data.remaining());
                datagramProcessingChain.processDatagram(data.slice(), firstInitialPacketMetaData);
            }

        } catch (TransportError error) {
            disposed = true;
            serverConnection.connectionError(error);
        } catch (Throwable error) {
            disposed = true;
            serverConnection.abortConnection(error);
        }
    }

    @Override
    public String toString() {
        return "ServerConnectionThread[" + Bytes.bytesToHex(getOriginalDestinationConnectionId()) + "]";
    }

    private DatagramFilter wrapWithFilters(PacketParser parser, Consumer<Integer> receivedPayloadBytesCounterFunction, Runnable postProcessingFunction) {
        return
                // The anti amplification tracking filter is added first, because it must count any packet that makes it to the connection.
                new AntiAmplificationTrackingFilter(receivedPayloadBytesCounterFunction,
                        new ClientAddressFilter(firstInitialPacketMetaData.sourceAddress(), log,
                                new ClientInitialScidFilter(serverConnection.getInitialClientConnectionId(), log,
                                        new InitialPacketMinimumSizeFilter(log,
                                                new DatagramPostProcessingFilter(postProcessingFunction, log,
                                                        new DatagramParserFilter(parser))))));
    }

}
