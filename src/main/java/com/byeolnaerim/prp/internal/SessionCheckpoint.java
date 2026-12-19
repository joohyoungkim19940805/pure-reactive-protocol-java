package com.byeolnaerim.prp.internal;

import com.byeolnaerim.prp.StreamAcceptor;
import com.byeolnaerim.prp.core.CompactFrameCodec;
import com.byeolnaerim.prp.core.FrameCodec;
import com.byeolnaerim.prp.core.FrameKind;
import com.byeolnaerim.prp.core.ProtocolFrame;
import com.byeolnaerim.prp.core.ProtocolLimits;
import com.byeolnaerim.prp.error.ConnectionLostException;
import com.byeolnaerim.prp.transport.ResumableTransport.Limits;
import com.byeolnaerim.prp.transport.ResumeStore;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Set;
import java.util.function.LongFunction;
import java.util.List;
import java.util.Map;

/** Projection of the ordered PRP wire. Never serialize application objects or replay completed calls. */
public final class SessionCheckpoint {
    private static final int FORMAT = 0x50524301;
    private static final int DELTA = 0x50524401;
    private static final int MAX_DELTAS = 32;
    private final Set<BigInteger> changed = new LinkedHashSet<>();
    private int imageSize, deltas;
    private long savedLast, savedAt;
    private final ResumeStore store;
    private final Limits limits;
    private final String key;
    final StreamAcceptor rebind;
    private long revision;
    private boolean retiring;
    private boolean compact;
    private ProtocolLimits inbound, outbound;
    private byte[] hello, welcome;
    public long epoch, received, confirmed, highestSent, last;
    public final List<byte[]> unconfirmed = new ArrayList<>();
    BigInteger highestRemote = BigInteger.ZERO, nextLocal = BigInteger.TWO;
    final Map<BigInteger, Active> streams = new LinkedHashMap<>();
    boolean restoring;

    static final class Active {
        final byte[] open;
        final boolean local;
        long inCredit, outCredit;
        boolean inClosed, outClosed;
        long remaining;
        final List<byte[]> fragments = new ArrayList<>();

        Active(byte[] open, boolean local) {
            this.open = open;
            this.local = local;
        }
    }

    public SessionCheckpoint(ResumeStore store, Limits limits, String scope, byte[] token, StreamAcceptor rebind) {
        this.store = store;
        this.limits = limits;
        this.rebind = rebind;
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(scope.getBytes(StandardCharsets.UTF_8));
            key = HexFormat.of().formatHex(digest.digest(token));
        } catch (NoSuchAlgorithmException impossible) { throw new AssertionError(impossible); }
    }

    void configure(boolean compact, ProtocolLimits inbound, ProtocolLimits outbound) {
        this.compact = compact;
        this.inbound = inbound;
        this.outbound = outbound;
    }

    ProtocolFrame decode(byte[] bytes, boolean local) {
        ProtocolLimits codec = local ? outbound : inbound;
        return compact ? CompactFrameCodec.decode(bytes, codec) : FrameCodec.decode(bytes, codec);
    }

    public byte[] hello() { return hello; }
    public boolean matchesWelcome(byte[] frame) { return java.util.Arrays.equals(welcome, frame); }

    public void record(byte[] raw, boolean local) {
        recordAndCheckProbe(raw, local);
    }

    /** Classify while decoding so the transport never has to parse compact frames twice. */
    public boolean recordAndCheckProbe(byte[] raw, boolean local) {
        if (!local && hello == null) { hello = raw; return false; }
        if (local && welcome == null) { welcome = raw; return false; }
        if (welcome == null || inbound == null) throw new ConnectionLostException("PRS1 bootstrap incomplete.");
        ProtocolFrame frame = decode(raw, local);
        BigInteger id = frame.streamId();
        if (id.signum() == 0) {
            if (frame.kind() == FrameKind.CLOSE || frame.kind() == FrameKind.ERROR) retiring = true;
            return frame.kind() == FrameKind.PING || frame.kind() == FrameKind.PONG;
        }
        changed.add(id);
        if (frame.kind() == FrameKind.OPEN) {
            if (local) nextLocal = id.add(BigInteger.TWO);
            else highestRemote = id;
            streams.put(id, new Active(raw, local));
            return false;
        }
        Active stream = streams.get(id);
        if (stream == null) return false; // late data or cancellation
        switch (frame.kind()) {
            case DEMAND -> {
                if (local) stream.inCredit = Math.min(0xffffffffL, stream.inCredit + frame.credit());
                else stream.outCredit = Math.min(0xffffffffL, stream.outCredit + frame.credit());
            }
            case DATA -> {
                if (local) stream.outCredit--;
                else {
                    stream.inCredit--;
                    if (frame.fragmentLength() > 0) {
                        stream.remaining = frame.fragmentLength() - frame.payload().length;
                        stream.fragments.add(raw);
                    }
                }
            }
            case FRAGMENT -> {
                if (!local) {
                    stream.remaining -= frame.payload().length;
                    if (stream.remaining == 0) stream.fragments.clear();
                    else stream.fragments.add(raw);
                }
            }
            case COMPLETE -> {
                if (local) stream.outClosed = true;
                else stream.inClosed = true;
                if (stream.inClosed && stream.outClosed) streams.remove(id);
            }
            case CANCEL, ERROR -> streams.remove(id);
            default -> { }
        }
        return false;
    }

    private static void put(DataOutputStream out, byte[] bytes) throws IOException {
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static byte[] read(DataInputStream in, int max) throws IOException {
        int size = in.readInt();
        if (size < 1 || size > max || size > in.available()) throw new IOException("Invalid PRS1 field.");
        return in.readNBytes(size);
    }

    public boolean renewalDue(long intervalMillis) {
        return System.currentTimeMillis() - savedAt >= intervalMillis;
    }

    // Calls are serialized by the per-session mailbox, including completion.
    public CompletionStage<Void> saveAsync(long epoch, long received, long confirmed, long highestSent,
                                           long last, LongFunction<byte[]> record) {
        if (retiring) return retireAsync();
        if (revision < 0 || welcome == null) return CompletableFuture.completedFuture(null);
        boolean append = store instanceof ResumeStore.Incremental && imageSize > 0 && deltas < MAX_DELTAS;
        byte[] bytes = encode(append, epoch, received, confirmed, highestSent, last, record);
        if (append && bytes.length > limits.maxJournalBytes() - imageSize) {
            append = false;
            bytes = encode(false, epoch, received, confirmed, highestSent, last, record);
        }
        if (bytes.length > limits.maxJournalBytes()) throw new ConnectionLostException("PRS1 checkpoint budget exhausted.");
        long now = System.currentTimeMillis();
        long expires = now + limits.window().toMillis();
        int size = append ? imageSize + bytes.length : bytes.length;
        int count = append ? deltas + 1 : 0;
        var result = append ? ((ResumeStore.Incremental) store).appendAsync(key, revision, expires, bytes)
                            : store.compareAndSetAsync(key, revision, expires, bytes);
        return result.thenAccept(committed -> {
            if (!committed) {
                revision = -1;
                throw new ConnectionLostException("PRS1 ownership lost.");
            }
            revision++;
            savedLast = last;
            savedAt = now;
            imageSize = size;
            deltas = count;
            changed.clear();
        });
    }

    private byte[] encode(boolean append, long epoch, long received, long confirmed, long highestSent,
                          long last, LongFunction<byte[]> record) {
        var bytes = new ByteArrayOutputStream();
        try (var out = new DataOutputStream(bytes)) {
            out.writeInt(append ? DELTA : FORMAT);
            out.writeLong(epoch);
            out.writeLong(received);
            out.writeLong(confirmed);
            out.writeLong(highestSent);
            out.writeLong(last);
            if (!append) {
                put(out, hello);
                put(out, welcome);
            }
            put(out, highestRemote.toByteArray());
            put(out, nextLocal.toByteArray());
            var ids = append ? changed : streams.keySet();
            out.writeInt(ids.size());
            for (var id : ids) {
                put(out, id.toByteArray());
                Active stream = streams.get(id);
                if (append) out.writeBoolean(stream != null);
                if (stream == null) continue;
                put(out, stream.open);
                out.writeBoolean(stream.local);
                out.writeLong(stream.inCredit);
                out.writeLong(stream.outCredit);
                out.writeBoolean(stream.inClosed);
                out.writeBoolean(stream.outClosed);
                out.writeLong(stream.remaining);
                out.writeInt(stream.fragments.size());
                for (byte[] fragment : stream.fragments) put(out, fragment);
            }
            for (long n = append ? Math.max(savedLast, confirmed) : confirmed; n < last; )
                put(out, record.apply(++n));
            return bytes.toByteArray();
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    /** A detached link can fence a new epoch in its mandatory conditional write. */
    public boolean canFenceOnSave() {
        return revision > 0 && welcome != null && !retiring;
    }

    public CompletionStage<Boolean> ownsRevisionAsync() {
        if (revision <= 0) return CompletableFuture.completedFuture(false);
        return store.ownsRevisionAsync(key, revision, limits.maxJournalBytes());
    }

    public CompletionStage<Void> retireAsync() {
        long expected = revision;
        revision = -1;
        if (expected <= 0) return CompletableFuture.completedFuture(null);
        return store.compareAndSetAsync(key, expected, 0, null).thenAccept(ignored -> {});
    }

    public CompletionStage<Boolean> loadAsync(long attempt, long ack) {
        return store.loadAsync(key, limits.maxJournalBytes()).thenApply(snapshot -> {
            if (snapshot == null || snapshot.revision() <= 0 || snapshot.bytes().length > limits.maxJournalBytes())
                return false;
            try (var in = new DataInputStream(new ByteArrayInputStream(snapshot.bytes()))) {
                if (in.readInt() != FORMAT || !apply(in, false)) return false;
                int count = 0;
                while (in.available() > 0) {
                    if (++count > MAX_DELTAS || in.readInt() != DELTA || !apply(in, true)) return false;
                }
                if (attempt <= epoch || ack < confirmed || ack > highestSent) return false;
                revision = snapshot.revision();
                // A new owner always starts a fresh base, including after an upgrade.
                restoring = true;
                return true;
            } catch (IOException error) { throw new UncheckedIOException(error); }
        });
    }

    private boolean apply(DataInputStream in, boolean append) throws IOException {
        long oldLast = last, oldConfirmed = confirmed;
        long nextEpoch = in.readLong(), nextReceived = in.readLong(), nextConfirmed = in.readLong();
        long sent = in.readLong(), nextLast = in.readLong();
        if (nextEpoch < epoch || nextReceived < Math.max(1, received) || nextConfirmed < confirmed ||
                sent < highestSent || nextConfirmed > sent || sent > nextLast || nextLast < last ||
                nextLast - nextConfirmed > limits.maxJournalFrames()) return false;
        epoch = nextEpoch;
        received = nextReceived;
        confirmed = nextConfirmed;
        highestSent = sent;
        last = nextLast;
        if (!append) {
            hello = read(in, limits.maxFrameBytes());
            welcome = read(in, limits.maxFrameBytes());
        }
        highestRemote = new BigInteger(read(in, 9));
        nextLocal = new BigInteger(read(in, 9));
        int count = in.readInt();
        if (count < 0 || count > in.available() / 6) return false;
        for (int i = 0; i < count; i++) {
            BigInteger id = new BigInteger(read(in, 9));
            if (append && !in.readBoolean()) {
                streams.remove(id);
                continue;
            }
            Active stream = new Active(read(in, limits.maxFrameBytes()), in.readBoolean());
            stream.inCredit = in.readLong();
            stream.outCredit = in.readLong();
            stream.inClosed = in.readBoolean();
            stream.outClosed = in.readBoolean();
            stream.remaining = in.readLong();
            int fragments = in.readInt();
            if (stream.inCredit < 0 || stream.outCredit < 0 || fragments < 0 || stream.remaining < 0) return false;
            for (int n = 0; n < fragments; n++) stream.fragments.add(read(in, limits.maxFrameBytes()));
            streams.put(id, stream);
        }
        if (append) unconfirmed.subList(0, (int) (Math.min(confirmed, oldLast) - oldConfirmed)).clear();
        for (long n = Math.max(oldLast, confirmed); n < last; n++)
            unconfirmed.add(read(in, limits.maxFrameBytes() + 13));
        return true;
    }
}
