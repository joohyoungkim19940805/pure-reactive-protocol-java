package com.byeolnaerim.prp.webtransport.kwik;

import com.byeolnaerim.prp.webtransport.WebTransportStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import tech.kwik.core.QuicStream;

final class KwikWebTransportStream implements WebTransportStream {
    private static final int READ_BUFFER_BYTES = 16 * 1024;

    private final QuicStream stream;
    private final InputStream input;
    private final boolean bidirectional;
    private final ExecutorService executor;
    private final Runnable terminalCallback;
    private record Write(byte[] bytes, CompletableFuture<Void> result) {}

    private final boolean reliableReset;
    // The queue includes the in-flight write until it completes.
    private final ArrayDeque<Write> writes = new ArrayDeque<>();
    private boolean writing;
    private boolean closing;
    private boolean notified;
    private final AtomicBoolean reading = new AtomicBoolean();
    private final AtomicBoolean terminal = new AtomicBoolean();
    private volatile Consumer<byte[]> dataHandler = ignored -> {};
    private Runnable closeHandler = () -> {};
    private Consumer<Throwable> errorHandler = ignored -> {};
    private Throwable terminalError;

    KwikWebTransportStream(
        QuicStream stream,
        InputStream input,
        boolean bidirectional,
        boolean reliableReset,
        ExecutorService executor,
        Runnable terminalCallback
    ) {
        this.stream = Objects.requireNonNull(stream, "stream");
        this.input = Objects.requireNonNull(input, "input");
        this.bidirectional = bidirectional;
        this.reliableReset = reliableReset;
        this.executor = Objects.requireNonNull(executor, "executor");
        this.terminalCallback = terminalCallback == null ? () -> {} : terminalCallback;
    }

    @Override
    public boolean isBidirectional() {
        return bidirectional;
    }

    @Override
    public long streamId() {
        return stream.getStreamId();
    }

    @Override
    public void onData(Consumer<byte[]> handler) {
        dataHandler = Objects.requireNonNull(handler, "handler");
        startReading();
    }

    @Override
    public void onClose(Runnable handler) {
        synchronized (writes) {
            closeHandler = Objects.requireNonNull(handler, "handler");
            if (!notified || terminalError != null) return;
        }
        safeRun(handler);
    }

    @Override
    public void onError(Consumer<Throwable> handler) {
        Throwable error;
        synchronized (writes) {
            errorHandler = Objects.requireNonNull(handler, "handler");
            error = terminalError;
            if (!notified || error == null) return;
        }
        safeError(handler, error);
    }

    @Override
    public CompletableFuture<Void> write(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        if (!bidirectional) {
            return CompletableFuture.failedFuture(new IllegalStateException("Cannot write to an incoming unidirectional WebTransport stream."));
        }
        var result = new CompletableFuture<Void>();
        synchronized (writes) {
            if (closing || terminal.get()) {
                return CompletableFuture.failedFuture(new IllegalStateException("WebTransport stream is closed."));
            }
            writes.addLast(new Write(bytes.clone(), result));
            if (writing) return result;
            writing = true;
        }
        try {
            executor.execute(this::drainWrites);
        } catch (RuntimeException rejected) {
            fail(rejected);
        }
        return result;
    }

    private void drainWrites() {
        while (true) {
            Write next;
            boolean finish;
            synchronized (writes) {
                if (terminal.get()) return;
                next = writes.peekFirst();
                finish = next == null && closing;
                if (next == null) writing = false;
            }
            if (next == null) {
                if (finish) finishGracefulClose();
                return;
            }
            try {
                OutputStream output = stream.getOutputStream();
                output.write(next.bytes());
                output.flush();
            } catch (IOException | RuntimeException error) {
                fail(error);
                return;
            }
            synchronized (writes) {
                if (terminal.get()) return;
                writes.removeFirst();
            }
            next.result().complete(null);
        }
    }

    @Override
    public void close() {
        synchronized (writes) {
            if (closing || terminal.get()) return;
            closing = true;
            if (writing) return;
        }
        finishGracefulClose();
    }

    private void finishGracefulClose() {
        if (!terminal.compareAndSet(false, true)) return;
        Throwable failure = null;
        try {
            if (bidirectional) stream.getOutputStream().close();
        } catch (IOException | RuntimeException error) { failure = error; }
        try {
            stream.abortReading(KwikWebTransportProtocol.toHttp3Error(0));
        } catch (RuntimeException ignored) { }
        notifyTerminal(failure);
    }

    @Override
    public void reset(long errorCode) {
        if (!terminal.get()) resetWire(KwikWebTransportProtocol.toHttp3Error(errorCode));
    }

    void terminateWithSessionGone() {
        resetWire(KwikWebTransportProtocol.WT_SESSION_GONE);
    }

    private void resetWire(long wireError) {
        if (!terminal.compareAndSet(false, true)) return;
        rejectWrites(new IOException("WebTransport stream was reset."));
        try {
            stream.abortReading(wireError);
        } catch (RuntimeException ignored) { }
        try {
            if (bidirectional) {
                // The peer sent the association header. The reverse direction has zero header bytes.
                if (reliableReset) stream.resetStreamAt(wireError, 0);
                else stream.resetStream(wireError);
            }
        } catch (RuntimeException error) {
            notifyTerminal(error);
            return;
        }
        notifyTerminal(null);
    }

    private void rejectWrites(Throwable error) {
        List<Write> pending;
        synchronized (writes) {
            pending = List.copyOf(writes);
            writes.clear();
        }
        for (Write next : pending) next.result().completeExceptionally(error);
    }

    private void startReading() {
        if (!reading.compareAndSet(false, true) || terminal.get()) return;
        // The association header is consumed exactly, without pushback on WebTransport streams.
        if (stream.getInputStream() instanceof tech.kwik.core.stream.ReadableStream source) {
            source.whenReadable(executor, () -> drainReadable(source));
            return;
        }
        // Other QuicStream providers expose the legacy stream API only.
        executor.execute(() -> {
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            try {
                while (!terminal.get()) {
                    int read = input.read(buffer);
                    if (read < 0) {
                        completeFromPeer();
                        return;
                    }
                    if (read == 0) continue;
                    dataHandler.accept(Arrays.copyOf(buffer, read));
                }
            } catch (Throwable error) {
                if (!terminal.get()) fail(error);
            }
        });
    }

    private void drainReadable(tech.kwik.core.stream.ReadableStream source) {
        if (terminal.get()) return;
        try {
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            for (int i = 0; i < 16 && !terminal.get(); i++) {
                int count = source.poll(buffer);
                if (count < 0) { completeFromPeer(); return; }
                if (count == 0) break;
                dataHandler.accept(Arrays.copyOf(buffer, count));
            }
            if (!terminal.get()) source.whenReadable(executor, () -> drainReadable(source));
        } catch (Throwable error) {
            if (!terminal.get()) fail(error);
        }
    }

    private void completeFromPeer() {
        if (!terminal.compareAndSet(false, true)) return;
        rejectWrites(new IOException("Peer closed the WebTransport stream."));
        notifyTerminal(null);
    }

    private void fail(Throwable error) {
        if (!terminal.compareAndSet(false, true)) return;
        rejectWrites(error);
        notifyTerminal(error);
    }

    private void notifyTerminal(Throwable error) {
        Runnable closed;
        Consumer<Throwable> failed;
        synchronized (writes) {
            terminalError = error;
            notified = true;
            closed = closeHandler;
            failed = errorHandler;
        }
        terminalCallback.run();
        if (error == null) safeRun(closed);
        else safeError(failed, error);
    }

    private static void safeRun(Runnable callback) {
        try {
            callback.run();
        } catch (Throwable ignored) {
        }
    }

    private static void safeError(Consumer<Throwable> callback, Throwable error) {
        try {
            callback.accept(error);
        } catch (Throwable ignored) {
        }
    }
}
