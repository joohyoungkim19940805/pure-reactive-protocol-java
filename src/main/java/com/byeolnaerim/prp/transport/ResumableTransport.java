package com.byeolnaerim.prp.transport;

import com.byeolnaerim.prp.StreamAcceptor;
import com.byeolnaerim.prp.core.ProtocolLimits;
import com.byeolnaerim.prp.internal.SessionCheckpoint;
import com.byeolnaerim.prp.error.ConnectionLostException;
import com.byeolnaerim.prp.error.ProtocolViolationException;
import com.byeolnaerim.prp.internal.BoundedPublisher;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/** PRS1 reliable PRP/1 attachment. Every dial must use a fresh authenticated, confidential connection. */
public final class ResumableTransport implements ReactiveTransport {
    public static final String CAPABILITY = "prp.core.resume";
    private static final int MAGIC = 0x50525331;
    private static final byte START = 1, ACCEPT = 2, RESUME = 3, OK = 4, REJECT = 5, DATA = 6, ACK = 7;
    private static final ScheduledThreadPoolExecutor TIMER = new ScheduledThreadPoolExecutor(1,
        Thread.ofPlatform().daemon().name("prp-resume-timer").factory());
    static { TIMER.setRemoveOnCancelPolicy(true); }

    public record Limits(Duration window, Duration attemptTimeout, int maxJournalFrames, int maxJournalBytes, int maxFrameBytes) {
        public static final Limits DEFAULT = new Limits(Duration.ofSeconds(30), Duration.ofSeconds(5), 512,
            32 * 1024 * 1024, ProtocolLimits.DEFAULT.maxFrameBytes());
        public Limits {
            if (window.toMillis() <= 0 || attemptTimeout.toMillis() <= 0 || maxJournalFrames <= 0 ||
                maxJournalBytes <= 0 || maxFrameBytes <= 0 || maxFrameBytes > Integer.MAX_VALUE - 13)
                throw new IllegalArgumentException("Invalid PRS1 limits.");
        }
    }

    public interface Recovery extends TransportConnection {
        void listen(Consumer<Boolean> paused);
        void interrupt();
        default SessionCheckpoint checkpoint() { return null; }
        default void restored() {}
        default CompletionStage<Void> writeBatch(List<byte[]> frames) { throw new UnsupportedOperationException(); }
    }

    private final ReactiveTransport carrier;
    private final Limits limits;
    public ResumableTransport(ReactiveTransport carrier) { this(carrier, Limits.DEFAULT); }
    public ResumableTransport(ReactiveTransport carrier, Limits limits) {
        this.carrier = Objects.requireNonNull(carrier);
        this.limits = Objects.requireNonNull(limits);
    }
    @Override public String id() { return "prp-resume"; }

    @Override public CompletionStage<TransportConnection> connect() {
        return handshake(carrier, limits, wire -> wire.write(header(START, 0).array())
            .thenCompose(ignored -> wire.first).thenApply(response -> {
                var input = parse(response, ACCEPT, 37);
                byte[] token = new byte[32];
                input.get(token);
                Link link = new Link(limits, token, carrier, () -> {});
                link.bind(wire, 0);
                return link;
            }));
    }

    /** One per trusted endpoint. Scope must come from the authenticated server context. */
    public static final class Registry implements AutoCloseable {
        private record Key(String scope, String token) {}
        private final Map<Key, Link> sessions = new ConcurrentHashMap<>();
        private final SecureRandom random = new SecureRandom();
        private final Semaphore capacity;
        private final Limits limits;
        private final ResumeStore store;
        private final StreamAcceptor rebind;
        private volatile boolean closed;

        public Registry(int maxSessions, Limits limits) {
            this(maxSessions, limits, null, null);
        }

        /** The recovery acceptor rebinds surviving streams, including server-initiated ones. */
        public Registry(int maxSessions, Limits limits, ResumeStore store, StreamAcceptor rebind) {
            if ((store == null) != (rebind == null)) throw new IllegalArgumentException("Supply both store and recovery acceptor.");
            this.store = store;
            this.rebind = rebind;
            if (maxSessions <= 0) throw new IllegalArgumentException("Invalid PRS1 registry capacity.");
            this.limits = Objects.requireNonNull(limits);
            capacity = new Semaphore(maxSessions);
        }
        public int size() { return sessions.size(); }

        /** Pass every present result to runtime.accept(), including restored sessions. */
        public CompletionStage<Optional<ReactiveTransport>> accept(ReactiveTransport transport, String scope) {
            if (scope == null || scope.isBlank()) throw new IllegalArgumentException("Missing PRS1 scope.");
            return handshake(transport, limits, wire -> wire.first.thenCompose(request -> {
                if (closed || wire.released.get()) return reject(wire);
                byte[] token = new byte[32];
                boolean restore = request.length > 4 && request[4] == RESUME;
                long attempt, ack;
                if (restore) {
                    var input = parse(request, RESUME, 53);
                    input.get(token);
                    Link existing = sessions.get(new Key(scope, Base64.getEncoder().encodeToString(token)));
                    attempt = input.getLong();
                    ack = input.getLong();
                    if (existing != null) return existing.replace(wire, attempt, ack).thenApply(ignored -> Optional.empty());
                    if (store == null) return reject(wire);
                } else {
                    parse(request, START, 5);
                    random.nextBytes(token);
                    attempt = ack = 0;
                }
                if (!capacity.tryAcquire()) return reject(wire);
                Key key = new Key(scope, Base64.getEncoder().encodeToString(token));
                Link link = new Link(limits, token, null, () -> {
                    sessions.remove(key);
                    capacity.release();
                });
                if (store != null) link.checkpoint = new SessionCheckpoint(store, limits, scope, token, rebind);
                if (sessions.putIfAbsent(key, link) != null) {
                    capacity.release();
                    link.events.shutdown();
                    return CompletableFuture.failedFuture(new ConnectionLostException());
                }
                if (closed) {
                    link.close(null, "registry closed");
                    return reject(wire);
                }
                wire.abandon = () -> link.close(null, "handshake failed");
                if (wire.released.get()) {
                    wire.abandon.run();
                    return CompletableFuture.failedFuture(new ConnectionLostException());
                }
                CompletionStage<Void> admitted = restore ? link.restore(wire, attempt, ack)
                    : wire.write(header(ACCEPT, 32).put(token).array());
                return admitted.thenApply(ignored -> {
                    if (!restore) link.bind(wire, 0);
                    return Optional.<ReactiveTransport>of(new ReactiveTransport() {
                        @Override public String id() { return "prp-resume"; }
                        @Override public CompletionStage<TransportConnection> connect() { return CompletableFuture.completedFuture(link); }
                    });
                });
            }));
        }

        private static CompletionStage<Optional<ReactiveTransport>> reject(Wire wire) {
            return wire.write(header(REJECT, 0).array()).thenCompose(ignored ->
                CompletableFuture.failedFuture(new ConnectionLostException("PRS1 resume unavailable.")));
        }
        @Override public void close() {
            closed = true;
            sessions.values().forEach(Link::shutdown);
        }
    }

    private static ByteBuffer header(byte kind, int length) {
        return ByteBuffer.allocate(5 + length).putInt(MAGIC).put(kind);
    }
    private static ByteBuffer parse(byte[] bytes, byte kind, int length) {
        ByteBuffer input = ByteBuffer.wrap(bytes);
        if (bytes.length != length || length < 5 || input.getInt() != MAGIC || input.get() != kind)
            throw new ProtocolViolationException("Malformed PRS1 record.");
        return input;
    }

    private static <T> CompletionStage<T> handshake(ReactiveTransport transport, Limits limits,
            java.util.function.Function<Wire, CompletionStage<T>> action) {
        CompletableFuture<T> result = new CompletableFuture<>();
        result.orTimeout(limits.attemptTimeout.toMillis(), TimeUnit.MILLISECONDS);
        try {
            transport.connect().thenCompose(connection -> {
                Wire wire = new Wire(connection);
                result.whenComplete((value, error) -> { if (error != null) wire.release(); });
                if (result.isDone()) return CompletableFuture.<T>failedFuture(new ConnectionLostException());
                return connection.openLane(LaneRequirements.reliableOrdered(Math.max(53, limits.maxFrameBytes + 13)))
                    .thenCompose(lane -> {
                        if (result.isDone()) return CompletableFuture.failedFuture(new ConnectionLostException());
                        wire.lane = lane;
                        lane.incoming().subscribe(wire);
                        return action.apply(wire);
                    });
            }).whenComplete((value, error) -> {
                if (error != null) result.completeExceptionally(error);
                else result.complete(value);
            });
        } catch (Throwable error) { result.completeExceptionally(error); }
        return result;
    }

    private static final class Wire implements Flow.Subscriber<byte[]> {
        private final TransportConnection connection;
        private final CompletableFuture<byte[]> first = new CompletableFuture<>();
        private final CompletableFuture<Void> ended = new CompletableFuture<>();
        private final AtomicBoolean released = new AtomicBoolean();
        private volatile TransportLane lane;
        private volatile Runnable abandon = () -> {};
        private volatile Flow.Subscription subscription;
        private volatile Link owner;
        Wire(TransportConnection connection) { this.connection = connection; }
        CompletionStage<Void> write(byte[] bytes) {
            try { return lane.write(bytes); }
            catch (Throwable error) { return CompletableFuture.failedFuture(error); }
        }
        @Override public void onSubscribe(Flow.Subscription next) { subscription = next; next.request(1); }
        @Override public void onNext(byte[] bytes) {
            if (!first.complete(bytes)) owner.receive(this, bytes);
        }
        @Override public void onError(Throwable error) { onComplete(); }
        @Override public void onComplete() {
            first.completeExceptionally(new ConnectionLostException());
            ended.complete(null);
        }
        void release() {
            if (!released.compareAndSet(false, true)) return;
            abandon.run();
            if (subscription != null) subscription.cancel();
            try { connection.close(null, "release PRS1 carrier"); } catch (RuntimeException ignored) { }
        }
    }

    private record Entry(byte[] bytes, CompletableFuture<Void> written) {}

    // Serialize binding, ACK and delivery decisions. Only one read and one write per wire
    // are in flight. No carrier I/O or user callbacks execute under the registry lock.
    private static final class Link implements Recovery, TransportLane {
        private final Limits limits;
        private final byte[] token;
        private final ReactiveTransport dial;
        private final Runnable unregister;
        private final java.util.concurrent.ExecutorService events = java.util.concurrent.Executors.newSingleThreadExecutor(
            Thread.ofVirtual().name("prp-resume").factory());
        private final BoundedPublisher<byte[]> incoming = new BoundedPublisher<>(64);
        private final CompletableFuture<TransportCloseEvent> closed = new CompletableFuture<>();
        private final AtomicBoolean claimed = new AtomicBoolean();
        private final Map<Long, Entry> journal = new LinkedHashMap<>();
        private SessionCheckpoint checkpoint;
        private Wire restoring;
        private ScheduledFuture<?> renewal;
        private Wire wire;
        private long epoch, received, confirmed, highestSent, last, cursor;
        private int journalBytes;
        private boolean sending, ackPending, lastWasAck;
        private ScheduledFuture<?> expiry, retry;
        private Consumer<Boolean> notify = ignored -> {};

        Link(Limits limits, byte[] token, ReactiveTransport dial, Runnable unregister) {
            this.limits = limits;
            this.token = token;
            this.dial = dial;
            this.unregister = unregister;
        }

        private void execute(Runnable action, Runnable rejected) {
            try {
                events.execute(() -> {
                    if (closed.isDone()) { rejected.run(); return; }
                    try { action.run(); }
                    catch (Throwable error) { end(error, "PRS1 failure"); rejected.run(); }
                });
            } catch (java.util.concurrent.RejectedExecutionException ended) { rejected.run(); }
        }

        @Override public String id() { return "prp-resume"; }
        @Override public int maxFrameBytes() { return limits.maxFrameBytes; }
        @Override public TransportDescription description() { return new TransportDescription(id(), List.of("reliable", "ordered")); }
        @Override public CompletionStage<TransportCloseEvent> closed() { return closed; }
        @Override public CompletionStage<TransportLane> openLane(LaneRequirements requirements) {
            if (!supportsLane(requirements) || !claimed.compareAndSet(false, true))
                return CompletableFuture.failedFuture(new IllegalArgumentException("PRS1 exposes one ordered reliable lane."));
            return CompletableFuture.completedFuture(this);
        }
        @Override public Flow.Publisher<byte[]> incoming() { return incoming; }
        @Override public void listen(Consumer<Boolean> listener) {
            execute(() -> { notify = listener; if (expiry != null) notify.accept(true); }, () -> {});
        }
        @Override public void interrupt() { execute(() -> { if (wire != null) lost(wire); }, () -> {}); }

        @Override public SessionCheckpoint checkpoint() { return checkpoint; }

        private void save() {
            checkpoint.save(epoch, received, confirmed, highestSent, last, journal.values().stream().map(Entry::bytes)::iterator);
        }

        private CompletionStage<Void> restore(Wire next, long attempt, long ack) {
            var result = new CompletableFuture<Void>();
            execute(() -> {
                if (!checkpoint.load(attempt, ack)) {
                    next.write(header(REJECT, 0).array()).whenComplete((v, e) -> result.completeExceptionally(
                        new ConnectionLostException("PRS1 recovery unavailable.")));
                    return;
                }
                epoch = attempt;
                received = checkpoint.received;
                confirmed = checkpoint.confirmed;
                highestSent = checkpoint.highestSent;
                last = checkpoint.last;
                long position = confirmed;
                for (byte[] record : checkpoint.unconfirmed) {
                    if (parse(record, DATA, record.length).getLong() != ++position)
                        throw new ProtocolViolationException("Invalid PRS1 checkpoint journal.");
                    journalBytes += record.length;
                    journal.put(position, new Entry(record, new CompletableFuture<>()));
                }
                checkpoint.unconfirmed.clear();
                acknowledge(ack);
                if (next.released.get()) throw new ConnectionLostException();
                save(); // compare-and-set fences the previous writer before any restored callbacks
                restoring = next;
                expiry = TIMER.schedule(() -> execute(this::abandonRestore, () -> {}), limits.attemptTimeout.toMillis(), TimeUnit.MILLISECONDS);
                incoming.emit(checkpoint.hello());
                result.complete(null);
            }, () -> result.completeExceptionally(new ConnectionLostException()));
            return result;
        }

        private void abandonRestore() {
            if (restoring == null) return;
            checkpoint = null;
            end(new ConnectionLostException("PRS1 restore interrupted."), "restore interrupted");
        }

        @Override public void restored() {
            execute(() -> {
                Wire next = restoring;
                if (next == null) return;
                next.write(header(OK, 16).putLong(epoch).putLong(received).array()).whenComplete((v, error) ->
                    execute(() -> {
                        if (error != null || next.released.get()) { abandonRestore(); return; }
                        restoring = null;
                        activate(next, confirmed);
                    }, next::release));
            }, () -> {});
        }

        @Override public CompletionStage<Void> write(byte[] frame) { return writeBatch(List.of(frame)); }

        @Override public CompletionStage<Void> writeBatch(List<byte[]> frames) {
            CompletableFuture<Void> result = new CompletableFuture<>();
            execute(() -> {
                if (restoring != null && !welcomeChecked) {
                    if (frames.size() != 1 || !checkpoint.matchesWelcome(frames.getFirst()))
                        throw new ProtocolViolationException("Incompatible PRS1 recovery runtime.");
                    welcomeChecked = true;
                    result.complete(null);
                    return;
                }
                for (byte[] frame : frames) {
                    if (frame.length == 0 || frame.length > limits.maxFrameBytes || last == Long.MAX_VALUE ||
                        journal.size() >= limits.maxJournalFrames || frame.length + 13 > limits.maxJournalBytes - journalBytes)
                        throw new ConnectionLostException("PRS1 replay budget exhausted.");
                    if (checkpoint != null) checkpoint.record(frame, true);
                    byte[] bytes = header(DATA, 8 + frame.length).putLong(++last).put(frame).array();
                    journalBytes += bytes.length;
                    journal.put(last, new Entry(bytes, frame == frames.getLast() ? result : new CompletableFuture<>()));
                }
                if (checkpoint != null && (wire == null || sending || (ackPending && !lastWasAck) || cursor < highestSent)) save();
                pump();
            }, () -> result.completeExceptionally(new ConnectionLostException()));
            return result;
        }
        private boolean welcomeChecked;

        private void acknowledge(long value) {
            if (value < confirmed || value > highestSent) throw new ProtocolViolationException("Invalid PRS1 acknowledgement.");
            while (confirmed < value) {
                Entry entry = journal.remove(++confirmed);
                journalBytes -= entry.bytes.length;
                entry.written.complete(null);
            }
        }

        private void pump() {
            Wire source = wire;
            if (source == null || sending) return;
            Entry entry = ackPending && !lastWasAck ? null : journal.get(cursor + 1);
            if (entry == null && !ackPending) return;
            sending = true;
            lastWasAck = entry == null;
            if (entry != null) {
                if (++cursor > highestSent) {
                    highestSent = cursor;
                    if (checkpoint != null) save();
                }
            }
            else ackPending = false;
            byte[] bytes = entry == null ? header(ACK, 8).putLong(received).array() : entry.bytes;
            source.write(bytes).whenComplete((ignored, error) -> execute(() -> {
                if (source != wire) return;
                if (error != null) { lost(source); return; }
                if (entry != null) entry.written.complete(null);
                sending = false;
                pump();
            }, () -> {}));
        }

        private void receive(Wire source, byte[] bytes) {
            execute(() -> {
                if (source != wire) return;
                if (bytes.length > 4 && bytes[4] == ACK) {
                    acknowledge(parse(bytes, ACK, 13).getLong());
                    if (checkpoint != null) save();
                } else {
                    if (bytes.length <= 13 || bytes.length > limits.maxFrameBytes + 13 ||
                        parse(bytes, DATA, bytes.length).getLong() != received + 1 || received == Long.MAX_VALUE)
                        throw new ProtocolViolationException("Invalid PRS1 delivery sequence.");
                    byte[] raw = Arrays.copyOfRange(bytes, 13, bytes.length);
                    received++;
                    if (checkpoint != null) {
                        checkpoint.record(raw, false);
                        save();
                    }
                    if (!incoming.emit(raw)) throw new ConnectionLostException("PRS1 inbound queue exhausted.");
                    ackPending = true;
                    pump();
                }
                source.subscription.request(1);
            }, () -> {});
        }

        private void lost(Wire previous) {
            if (previous != wire) return;
            wire = null;
            previous.release();
            if (renewal != null) renewal.cancel(false);
            if (checkpoint != null) save();
            expiry = TIMER.schedule(() -> execute(() -> {
                if (wire == null) end(new ConnectionLostException("PRS1 recovery window expired."), "expired");
            }, () -> {}), limits.window.toMillis(), TimeUnit.MILLISECONDS);
            notify.accept(true);
            if (dial != null) schedule(100);
        }

        private void schedule(long delay) {
            retry = TIMER.schedule(() -> execute(() -> {
                long attempt = ++epoch;
                byte[] request = header(RESUME, 48).put(token).putLong(attempt).putLong(received).array();
                handshake(dial, limits, next -> next.write(request).thenCompose(ignored -> next.first).thenApply(reply -> {
                    var input = parse(reply, OK, 21);
                    if (input.getLong() != attempt) throw new ProtocolViolationException("Stale PRS1 epoch.");
                    bind(next, input.getLong());
                    return next;
                })).whenComplete((ignored, error) -> {
                    if (error == null) return;
                    execute(() -> {
                        if (error instanceof ProtocolViolationException || error.getCause() instanceof ProtocolViolationException)
                            end(error, "resume rejected");
                        else schedule(Math.min(2000, delay * 2));
                    }, () -> {});
                });
            }, () -> {}), ThreadLocalRandom.current().nextLong(delay * 3 / 4, delay * 5 / 4), TimeUnit.MILLISECONDS);
        }

        private CompletionStage<Void> replace(Wire next, long attempt, long ack) {
            CompletableFuture<Void> result = new CompletableFuture<>();
            Runnable reject = () -> result.completeExceptionally(new ConnectionLostException("Rejected PRS1 attachment."));
            execute(() -> {
                if (checkpoint != null && !checkpoint.ownsRevision()) {
                    checkpoint = null;
                    throw new ConnectionLostException("PRS1 session was transferred.");
                }
                if (restoring != null || attempt <= epoch || ack < confirmed || ack > highestSent) { reject.run(); return; }
                epoch = attempt;
                if (wire != null) lost(wire);
                if (checkpoint != null) save();
                next.write(header(OK, 16).putLong(epoch).putLong(received).array()).whenComplete((ignored, error) ->
                    execute(() -> {
                        if (error != null || attempt != epoch || next.released.get()) { reject.run(); return; }
                        activate(next, ack);
                        result.complete(null);
                    }, reject));
            }, reject);
            return result;
        }

        private void bind(Wire next, long ack) {
            execute(() -> activate(next, ack), next::release);
        }

        private void activate(Wire next, long ack) {
            if (next.released.get()) throw new ConnectionLostException();
            acknowledge(ack);
            cursor = ack;
            next.abandon = () -> {};
            wire = next;
            sending = ackPending = lastWasAck = false;
            if (expiry != null) {
                expiry.cancel(false);
                expiry = null;
                notify.accept(false);
            }
            if (checkpoint != null) {
                save();
                long delay = Math.max(1, limits.window.toMillis() / 3);
                renewal = TIMER.scheduleWithFixedDelay(() -> execute(() -> {
                    if (wire == next) save();
                }, () -> {}), delay, delay, TimeUnit.MILLISECONDS);
            }
            next.owner = this;
            next.ended.thenRun(() -> execute(() -> lost(next), () -> {}));
            next.subscription.request(1);
            pump();
        }

        @Override public CompletionStage<Void> close(String reason) { return close(null, reason); }
        @Override public CompletionStage<Void> close(Integer code, String reason) {
            execute(() -> end(null, reason), () -> {});
            return closed.thenApply(ignored -> null);
        }

        private void shutdown() {
            execute(() -> {
                if (checkpoint != null) {
                    if (wire != null) save();
                    checkpoint = null;
                }
                end(null, "registry closed");
            }, () -> {});
        }

        private void end(Throwable error, String reason) {
            if (!closed.complete(new TransportCloseEvent(null, reason))) return;
            events.shutdown();
            if (expiry != null) expiry.cancel(false);
            if (retry != null) retry.cancel(false);
            if (renewal != null) renewal.cancel(false);
            unregister.run();
            if (restoring != null) restoring.release();
            if (wire != null) wire.release();
            wire = null;
            for (Entry entry : journal.values())
                entry.written.completeExceptionally(error == null ? new ConnectionLostException() : error);
            journal.clear();
            if (error == null) incoming.complete();
            else incoming.fail(error);
            if (checkpoint != null) checkpoint.retire();
        }
    }
}
