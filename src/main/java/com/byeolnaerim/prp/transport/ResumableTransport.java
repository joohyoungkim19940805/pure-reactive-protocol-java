package com.byeolnaerim.prp.transport;

import com.byeolnaerim.prp.StreamAcceptor;
import com.byeolnaerim.prp.core.ProtocolLimits;
import com.byeolnaerim.prp.internal.SessionCheckpoint;
import java.util.ArrayDeque;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import com.byeolnaerim.prp.error.ConnectionLostException;
import com.byeolnaerim.prp.error.ProtocolViolationException;
import com.byeolnaerim.prp.internal.BoundedPublisher;
import java.nio.ByteBuffer;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.ArrayList;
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
    public static final String PROBES = "prp.core.resume.probes";
    private static final int MAGIC = 0x50525331;
    private static final byte START = 1, ACCEPT = 2, RESUME = 3, OK = 4, REJECT = 5, DATA = 6, ACK = 7, PROBE = 8, REPLY = 9;
    private static final ScheduledThreadPoolExecutor TIMER = new ScheduledThreadPoolExecutor(1,
        Thread.ofPlatform().daemon().name("prp-resume-timer").factory());
    private static final ResumeDialQueue REDIALS = new ResumeDialQueue(TIMER);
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

    /** Only negotiated peers can use unsequenced, attachment-local liveness records. */
    public interface Probes extends Recovery {
        void enableProbes();
        void checkLiveness(long intervalMillis, long timeoutMillis);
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
                // Until activation the candidate must never retire the last durable image,
                // even if its carrier times out while loading or fencing the old owner.
                if (restore) link.restoring = wire;
                if (sessions.putIfAbsent(key, link) != null) {
                    capacity.release();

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
        private CompletionStage<Void> output;
        private volatile long lastInbound, writingSince;
        private long lastConfirmed, nextProbe, outstanding;
        private int window, credits;
        private boolean interrupted;

        Wire(TransportConnection connection) { this.connection = connection; }

        // After the preface the link loop owns the writer. A probe may overtake
        // a pending checkpoint but must never overlap a physical lane write.
        CompletionStage<Void> write(byte[] bytes) {
            if (output == null || output.toCompletableFuture().isDone()) return output = send(bytes);
            return output = output.thenCompose(ignored -> send(bytes));
        }

        private CompletionStage<Void> send(byte[] bytes) {
            if (released.get()) return CompletableFuture.failedFuture(new ConnectionLostException());
            writingSince = System.nanoTime();
            try { return lane.write(bytes).whenComplete((ignored, error) -> writingSince = 0); }
            catch (Throwable error) { writingSince = 0; return CompletableFuture.failedFuture(error); }
        }
        @Override public void onSubscribe(Flow.Subscription next) { subscription = next; next.request(1); }
        @Override public void onNext(byte[] bytes) {
            if (first.complete(bytes)) return;
            if (owner.probes && bytes.length >= 5) {
                if (bytes[4] == PROBE || bytes[4] == REPLY) {
                    owner.loop.execute(() -> owner.control(this, bytes));
                    return;
                }
                // Timestamp at the carrier. Finishing an old checkpoint proves
                // nothing about the peer's current reachability.
                if (bytes[4] == DATA) lastInbound = System.nanoTime();
            }
            owner.receive(this, bytes);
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

    private record Entry(byte[] bytes, CompletableFuture<Void> written, boolean probe) {}

    // Serialize binding, ACK and delivery decisions. A durable receiver can stage a bounded burst
    // while a prior checkpoint is in flight. No carrier I/O or user callbacks execute under the registry lock.
    private static final class Link implements Probes, TransportLane {
        private volatile boolean probes;
        private final Limits limits;
        private final byte[] token;
        private final ReactiveTransport dial;
        private final Runnable unregister;
        private static final AtomicInteger NEXT = new AtomicInteger();
        private static final Executor[] LOOPS = new Executor[Math.max(2, Math.min(16, Runtime.getRuntime().availableProcessors()))];
        static {
            var factory = Thread.ofPlatform().daemon(true).inheritInheritableThreadLocals(false).name("prp-resume-", 0).factory();
            Arrays.setAll(LOOPS, i -> Executors.newSingleThreadExecutor(factory));
        }

        private final Executor loop = LOOPS[Math.floorMod(NEXT.getAndIncrement(), LOOPS.length)];
        private record Event(Runnable action, Runnable rejected) {}
        private final ArrayDeque<Event> events = new ArrayDeque<>();
        private boolean dispatched, suspended, terminating, overloaded;
        private Runnable rejectCurrent;
        private static final int INPUT_CAPACITY = 64;
        private final BoundedPublisher<byte[]> incoming = new BoundedPublisher<>(INPUT_CAPACITY);
        private final CompletableFuture<TransportCloseEvent> closed = new CompletableFuture<>();
        private final AtomicBoolean claimed = new AtomicBoolean();
        private final Map<Long, Entry> journal = new LinkedHashMap<>();
        private SessionCheckpoint checkpoint;
        private Wire restoring;
        private ScheduledFuture<?> renewal, flushAck;
        private Wire wire;
        private long epoch, received, confirmed, highestSent, last, cursor;
        private int journalBytes;
        private boolean sending, ackPending, lastWasAck;
        private ScheduledFuture<?> expiry;
        private ResumeDialQueue.Ticket retry;
        private Consumer<Boolean> notify = ignored -> {};

        Link(Limits limits, byte[] token, ReactiveTransport dial, Runnable unregister) {
            this.limits = limits;
            this.token = token;
            this.dial = dial;
            this.unregister = unregister;
        }

        private void execute(Runnable action, Runnable rejected) {
            synchronized (events) {
                // Bound concurrent sends and reads while storage is slow.
                if (events.size() < limits.maxJournalFrames + 64L && !overloaded) {
                    events.addLast(new Event(action, rejected));
                    if (!dispatched) {
                        dispatched = true;
                        loop.execute(this::drain);
                    }
                    return;
                }
                if (!overloaded) {
                    overloaded = true;
                    events.addFirst(new Event(() -> end(new ConnectionLostException("PRS1 event queue full."),
                            "PRS1 event queue full"), () -> {}));
                }
            }
            rejected.run();
        }

        private void drain() {
            for (int i = 0; i < 32; i++) {
                Event event;
                synchronized (events) {
                    event = events.pollFirst();
                    if (event == null) {
                        dispatched = false;
                        return;
                    }
                }
                if (terminating) event.rejected.run();
                else invoke(event);
                if (suspended) return;
            }
            loop.execute(this::drain);
        }

        private void invoke(Event event) {
            rejectCurrent = event.rejected;
            try { event.action.run(); }
            catch (Throwable error) { end(error, "PRS1 failure"); event.rejected.run(); }
            finally { rejectCurrent = null; }
        }

        // Park this mailbox only. Never let a later event overtake its durable write.
        private <T> void after(CompletionStage<T> operation, Consumer<T> continuation) {
            Runnable rejected = rejectCurrent;
            suspended = true;
            operation.whenCompleteAsync((value, error) -> {
                suspended = false;
                if (error != null) {
                    end(error, "PRS1 storage failure");
                    rejected.run();
                } else invoke(new Event(() -> continuation.accept(value), rejected));
                if (!suspended) drain();
            }, loop);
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

        @Override public void enableProbes() {
            loop.execute(() -> {
                probes = true;
                if (wire == null) return;
                wire.lastInbound = wire.lastConfirmed = System.nanoTime();
                if (checkpoint != null && wire.window == 1) {
                    wire.window = 2;
                    refill(wire, 0);
                }
            });
        }

        @Override public void checkLiveness(long intervalMillis, long timeoutMillis) {
            loop.execute(() -> {
                Wire current = wire;
                if (!probes || current == null || current.owner != this || current.interrupted || current.released.get()) return;
                long now = System.nanoTime();
                long inbound = TimeUnit.NANOSECONDS.toMillis(now - current.lastInbound);
                long unconfirmed = TimeUnit.NANOSECONDS.toMillis(now - current.lastConfirmed);
                long since = current.writingSince;
                long writing = since == 0 ? 0 : TimeUnit.NANOSECONDS.toMillis(now - since);
                // A continuously active reader can still have a dead return path.
                long idle = Math.max(inbound, unconfirmed);
                if (idle >= timeoutMillis || writing >= timeoutMillis) {
                    System.getLogger(ResumableTransport.class.getName()).log(System.Logger.Level.DEBUG,
                        "PRS1 liveness timeout: inbound={0} ms, unconfirmed={1} ms, writing={2} ms", inbound, unconfirmed, writing);
                    interruptCarrier(current);
                } else if (idle >= intervalMillis && current.outstanding == 0) {
                    if (++current.nextProbe == 0) current.nextProbe++;
                    current.outstanding = current.nextProbe;
                    sendControl(current, PROBE, current.outstanding);
                }
            });
        }

        private void control(Wire source, byte[] bytes) {
            if (wire != source || source.interrupted || source.released.get()) return;
            long id;
            try {
                id = parse(bytes, bytes[4], 13).getLong();
                if (id == 0 || (bytes[4] == REPLY && source.outstanding != id))
                    throw new ProtocolViolationException("Invalid PRS1 probe.");
            } catch (ProtocolViolationException failure) {
                execute(() -> { if (wire == source) end(failure, "invalid PRS1 probe"); }, () -> {});
                return;
            }
            source.lastInbound = System.nanoTime();
            if (bytes[4] == PROBE) sendControl(source, REPLY, id);
            else {
                source.outstanding = 0;
                source.lastConfirmed = source.lastInbound;
                source.subscription.request(1);
            }
        }

        private void sendControl(Wire source, byte kind, long id) {
            source.write(header(kind, 8).putLong(id).array()).whenCompleteAsync((ignored, error) -> {
                if (wire != source || source.interrupted) return;
                if (error != null) interruptCarrier(source);
                else if (kind == REPLY) source.subscription.request(1);
            }, loop);
        }

        private void interruptCarrier(Wire source) {
            if (wire != source || source.interrupted) return;
            source.interrupted = true;
            source.release();
            execute(() -> { if (wire == source) lost(source); }, () -> {});
            notify.accept(true);
        }

        @Override public SessionCheckpoint checkpoint() { return checkpoint; }

        private void save(Runnable continuation) {
            if (checkpoint == null) { continuation.run(); return; }
            if (flushAck != null) {
                flushAck.cancel(false);
                flushAck = null;
            }
            after(checkpoint.saveAsync(epoch, received, confirmed, highestSent, last,
                position -> journal.get(position).bytes), ignored -> continuation.run());
        }

        private CompletionStage<Void> restore(Wire next, long attempt, long ack) {
            var result = new CompletableFuture<Void>();
            execute(() -> after(checkpoint.loadAsync(attempt, ack), loaded -> {
                if (!loaded) {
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
                    journal.put(position, new Entry(record, new CompletableFuture<>(), false));
                }
                checkpoint.unconfirmed.clear();
                acknowledge(ack);
                if (next.released.get()) throw new ConnectionLostException();
                // Fence the previous owner before any restored callback.
                save(() -> {
                    expiry = TIMER.schedule(() -> execute(this::abandonRestore, () -> {}), limits.attemptTimeout.toMillis(), TimeUnit.MILLISECONDS);
                    incoming.emit(checkpoint.hello());
                    result.complete(null);
                });
            }), () -> result.completeExceptionally(new ConnectionLostException()));
            return result;
        }

        private void abandonRestore() {
            if (restoring == null) return;
            end(new ConnectionLostException("PRS1 restore interrupted."), "restore interrupted");
        }

        @Override public void restored() {
            execute(() -> {
                Wire next = restoring;
                if (next == null) return;
                next.write(header(OK, 16).putLong(epoch).putLong(received).array()).whenComplete((v, error) ->
                    execute(() -> {
                        if (error != null || next.released.get()) { abandonRestore(); return; }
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
                    boolean probe = checkpoint != null && checkpoint.recordAndCheckProbe(frame, true);
                    byte[] bytes = header(DATA, 8 + frame.length).putLong(++last).put(frame).array();
                    journalBytes += bytes.length;
                    journal.put(last, new Entry(bytes, frame == frames.getLast() ? result : new CompletableFuture<>(), probe));
                }
                // A new item queued behind a receipt is committed by pump before transmission,
                // or by lost before detachment. No position or write completion is visible yet.
                if (sending && lastWasAck && wire != null && last - cursor == frames.size()) return;
                if (checkpoint != null && (wire == null || sending || (ackPending && !lastWasAck) || cursor < highestSent))
                    save(this::pump);
                else pump();
            }, () -> result.completeExceptionally(new ConnectionLostException()));
            return result;
        }
        private boolean welcomeChecked;

        private boolean acknowledge(long value) {
            if (value < confirmed || value > highestSent) throw new ProtocolViolationException("Invalid PRS1 acknowledgement.");
            boolean flush = false;
            while (confirmed < value) {
                Entry entry = journal.remove(++confirmed);
                flush |= !entry.probe;
                journalBytes -= entry.bytes.length;
                entry.written.complete(null);
            }
            return flush;
        }

        private void pump() {
            Wire source = wire;
            if (source == null || sending) return;
            Entry entry = ackPending && !lastWasAck ? null : journal.get(cursor + 1);
            if (entry == null && !ackPending) return;
            sending = true;
            lastWasAck = entry == null;
            if (entry == null) ackPending = false;
            else if (++cursor > highestSent) {
                highestSent = cursor;
                save(() -> transmit(source, entry));
                return;
            }
            transmit(source, entry);
        }

        private void transmit(Wire source, Entry entry) {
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
            execute(new Delivery(source, bytes), () -> {});
        }

        // Reserve space for already requested DATA. At capacity, allow a single
        // lookahead for ACK or probes. A DATA in that slot must wait uncommitted.
        private void refill(Wire source, int completed) {
            if (source.interrupted || source.released.get()) return;
            source.credits -= completed;
            int target = Math.min(source.window, Math.max(1, INPUT_CAPACITY - incoming.size()));
            int request = target - source.credits;
            if (request > 0) {
                source.credits = target;
                source.subscription.request(request);
            }
        }

        private final class Delivery implements Runnable {
            private final Wire source;
            private final byte[] bytes;

            Delivery(Wire source, byte[] bytes) {
                this.source = source;
                this.bytes = bytes;
            }

            @Override public void run() {
                if (source != wire || source.interrupted) return;
                if (bytes.length > 4 && bytes[4] == ACK) {
                    // A receipt covering only PING/PONG prunes no application data. Fold it into
                    // the next write or lease renewal. Reattachment supplies the position again.
                    long before = confirmed;
                    boolean flush = acknowledge(parse(bytes, ACK, 13).getLong());
                    if (confirmed > before) source.lastConfirmed = System.nanoTime();
                    if (checkpoint != null && flush && flushAck == null) {
                        flushAck = TIMER.schedule(() -> execute(() -> {
                            if (flushAck != null) save(() -> {});
                        }, () -> {}), 5, TimeUnit.MILLISECONDS);
                    }
                    refill(source, 1);
                    return;
                }
                if (incoming.size() == INPUT_CAPACITY && incoming.deferIfFull(() -> execute(this, () -> {}))) return;
                // Merge only adjacent records already waiting on this attachment. Never
                // cross a receipt, a rebind, an outbound write or another mailbox event.
                var frames = new ArrayList<byte[]>(1);
                boolean established = checkpoint != null && received > 0;
                byte[] input = bytes;
                while (true) {
                    if (input.length <= 13 || input.length > limits.maxFrameBytes + 13 ||
                        parse(input, DATA, input.length).getLong() != received + 1 || received == Long.MAX_VALUE)
                        throw new ProtocolViolationException("Invalid PRS1 delivery sequence.");
                    byte[] raw = Arrays.copyOfRange(input, 13, input.length);
                    received++;
                    if (checkpoint != null) checkpoint.record(raw, false);
                    frames.add(raw);
                    if (!established) break;
                    synchronized (events) {
                        Event next = events.peekFirst();
                        if (next == null || !(next.action instanceof Delivery delivery) || delivery.source != source
                                || delivery.bytes.length <= 13 || delivery.bytes[4] != DATA) break;
                        events.removeFirst();
                        input = delivery.bytes;
                    }
                }
                save(() -> {
                    for (byte[] raw : frames) {
                        if (!incoming.emit(raw)) throw new ConnectionLostException("PRS1 inbound queue exhausted.");
                    }
                    ackPending = true;
                    pump();
                    refill(source, frames.size());
                });
            }
        }

        private void lost(Wire previous) {
            if (previous != wire) return;
            wire = null;
            previous.release();
            if (renewal != null) renewal.cancel(false);
            save(() -> detached(previous.interrupted));
        }

        private void detached(boolean alreadyNotified) {
            expiry = TIMER.schedule(() -> execute(() -> {
                if (wire == null) end(new ConnectionLostException("PRS1 recovery window expired."), "expired");
            }, () -> {}), limits.window.toMillis(), TimeUnit.MILLISECONDS);
            if (!alreadyNotified) notify.accept(true);
            if (dial != null) schedule(100);
        }

        private record Attachment(Wire next, long ack) {}

        private void schedule(long delay) {
            long jitter = ThreadLocalRandom.current().nextLong(delay * 3 / 4, delay * 5 / 4);
            retry = REDIALS.schedule(dial.reconnectScope(), jitter, ticket -> execute(() -> {
                long attempt = ++epoch;
                byte[] request = header(RESUME, 48).put(token).putLong(attempt).putLong(received).array();
                handshake(dial, limits, next -> next.write(request).thenCompose(ignored -> next.first).thenApply(reply -> {
                    var input = parse(reply, OK, 21);
                    if (input.getLong() != attempt) throw new ProtocolViolationException("Stale PRS1 epoch.");
                    return new Attachment(next, input.getLong());
                })).whenComplete((attachment, error) -> {
                    boolean rejected = error instanceof ProtocolViolationException
                            || error != null && error.getCause() instanceof ProtocolViolationException;
                    if (rejected) ticket.discard();
                    else ticket.finish(error != null);
                    if (error == null) {
                        bind(attachment.next(), attachment.ack());
                        return;
                    }
                    execute(() -> {
                        if (rejected) end(error, "resume rejected");
                        else schedule(Math.min(2000, delay * 2));
                    }, () -> {});
                });
            }, ticket::discard));
        }

        private CompletionStage<Void> replace(Wire next, long attempt, long ack) {
            CompletableFuture<Void> result = new CompletableFuture<>();
            Runnable reject = () -> result.completeExceptionally(new ConnectionLostException("Rejected PRS1 attachment."));
            execute(() -> {
                // Keep the preflight for a live handoff, before releasing the previous carrier.
                // A detached link already compares the unexpired revision when saving the epoch
                // and cannot send OK until that write succeeds.
                if (checkpoint == null || (wire == null && checkpoint.canFenceOnSave()))
                    attach(next, attempt, ack, result, reject);
                else after(checkpoint.ownsRevisionAsync(), owned -> {
                    if (owned) attach(next, attempt, ack, result, reject);
                    else {
                        checkpoint = null;
                        throw new ConnectionLostException("PRS1 session was transferred.");
                    }
                });
            }, reject);
            return result;
        }

        private void attach(Wire next, long attempt, long ack, CompletableFuture<Void> result, Runnable reject) {
            if (restoring != null || attempt <= epoch || ack < confirmed || ack > highestSent) { reject.run(); return; }
            epoch = attempt;
            Wire previous = wire;
            if (previous != null) {
                wire = null;
                previous.release();
                if (renewal != null) renewal.cancel(false);
            }
            save(() -> {
                if (previous != null) detached(previous.interrupted);
                next.write(header(OK, 16).putLong(epoch).putLong(received).array()).whenComplete((ignored, error) ->
                    execute(() -> {
                        if (error != null || attempt != epoch || next.released.get()) { reject.run(); return; }
                        activate(next, ack, () -> result.complete(null));
                    }, reject));
            });
        }

        private void bind(Wire next, long ack) {
            execute(() -> activate(next, ack), next::release);
        }

        private void activate(Wire next, long ack) {
            activate(next, ack, () -> {});
        }

        private void activate(Wire next, long ack, Runnable ready) {
            if (next.released.get()) throw new ConnectionLostException();
            acknowledge(ack);
            cursor = ack;
            next.abandon = () -> {};
            restoring = null;
            wire = next;
            sending = ackPending = lastWasAck = false;
            if (expiry != null) {
                expiry.cancel(false);
                expiry = null;
                notify.accept(false);
            }
            save(() -> {
                if (checkpoint != null) {
                    long delay = Math.max(1, limits.window.toMillis() / 3);
                    renewal = TIMER.scheduleWithFixedDelay(() -> execute(() -> {
                        if (wire == next && checkpoint.renewalDue(delay)) save(() -> {});
                    }, () -> {}), delay, delay, TimeUnit.MILLISECONDS);
                }
                next.lastInbound = next.lastConfirmed = System.nanoTime();
                next.owner = this;
                next.ended.thenRun(() -> loop.execute(() -> {
                    if (wire != next) return;
                    if (probes && suspended) interruptCarrier(next);
                    else execute(() -> { if (wire == next) lost(next); }, () -> {});
                }));
                // One extra credit on a single-read durable lane lets a probe
                // through while the first application record waits for storage.
                int window = checkpoint == null ? 1 : Math.max(1, Math.min(8,
                    Math.min(limits.maxJournalFrames, Math.min(512 * 1024, limits.maxJournalBytes) / (limits.maxFrameBytes + 13))));
                next.window = checkpoint != null && window == 1 && probes ? 2 : window;
                refill(next, 0);
                pump();
                ready.run();
            });
        }

        @Override public CompletionStage<Void> close(String reason) { return close(null, reason); }
        @Override public CompletionStage<Void> close(Integer code, String reason) {
            execute(() -> end(null, reason), () -> {});
            return closed.thenApply(ignored -> null);
        }

        private void shutdown() {
            execute(() -> {
                Runnable finish = () -> {
                    checkpoint = null;
                    end(null, "registry closed");
                };
                if (wire != null) save(finish);
                else finish.run();
            }, () -> {});
        }

        private void end(Throwable error, String reason) {
            if (terminating) return;
            terminating = true;
            closed.complete(new TransportCloseEvent(null, reason));
            if (expiry != null) expiry.cancel(false);
            if (retry != null) retry.cancel();
            if (renewal != null) renewal.cancel(false);
            if (flushAck != null) flushAck.cancel(false);
            unregister.run();
            if (restoring != null) restoring.release();
            if (wire != null) wire.release();
            wire = null;
            for (Entry entry : journal.values())
                entry.written.completeExceptionally(error == null ? new ConnectionLostException() : error);
            journal.clear();
            if (error == null) incoming.complete();
            else incoming.fail(error);
            if (checkpoint != null && restoring == null) checkpoint.retireAsync();
        }
    }
}
