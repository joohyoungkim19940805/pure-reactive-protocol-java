// Copyright 2026 PRP contributors. SPDX-License-Identifier: LGPL-3.0-or-later
package tech.kwik.core.recovery;

import java.time.Clock;
import java.time.Instant;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import tech.kwik.core.cc.CongestionController;
import tech.kwik.core.common.EncryptionLevel;
import tech.kwik.core.common.PnSpace;
import tech.kwik.core.frame.AckFrame;
import tech.kwik.core.frame.PingFrame;
import tech.kwik.core.impl.HandshakeState;
import tech.kwik.core.impl.Role;
import tech.kwik.core.log.NullLogger;
import tech.kwik.core.packet.ShortHeaderPacket;
import tech.kwik.core.send.Sender;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

class QueuedProbeTest {
    @Test void queuedAckSupersedesExpiredProbeButMissingAckStillTriggersOne() throws Exception {
        var input = new LinkedBlockingQueue<Runnable>();
        var sender = mock(Sender.class);
        var log = new NullLogger();
        var manager = new RecoveryManager(Clock.systemUTC(), Role.Server, new RttEstimator(log, 5),
            mock(CongestionController.class), sender, (count, duration) -> {}, log, input::add);
        try {
            manager.handshakeStateChangedEvent(HandshakeState.Confirmed);
            manager.packetSent(new ShortHeaderPacket(7, new byte[0], new PingFrame()), Instant.now(), ignored -> {});
            var pending = input.poll(2, TimeUnit.SECONDS);
            assertNotNull(pending);
            manager.onAckReceived(new AckFrame(7), PnSpace.App, Instant.now());
            assertFalse(manager.waitingForAcknowledgement());
            pending.run();
            verify(sender, after(100).never()).sendProbe(anyList(), any());
            manager.packetSent(new ShortHeaderPacket(8, new byte[0], new PingFrame()), Instant.now(), ignored -> {});
            var expired = input.poll(2, TimeUnit.SECONDS);
            assertNotNull(expired);
            expired.run();
            verify(sender, timeout(2000)).sendProbe(anyList(), eq(EncryptionLevel.App));
        } finally {
            manager.stopRecovery();
        }
    }
}
