package com.byeolnaerim.prp.transport;

import java.util.concurrent.CompletionStage;

public interface ReactiveTransport {
    String id();
    /** Stable destination shared by automatic PRS1 reconnects. Never include session credentials. */
    default Object reconnectScope() { return this; }
    CompletionStage<TransportConnection> connect();
}
