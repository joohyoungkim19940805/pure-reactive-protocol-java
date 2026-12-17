package com.byeolnaerim.prp.transport;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32C;

import static java.nio.file.StandardOpenOption.*;

/**
 * A private directory shared by PRS1 acceptors. One ordered writer batches CAS
 * operations per instance. A directory lock fences other processes and an
 * in-memory offset index follows their appends and atomic compactions.
 */
public final class FileResumeStore implements ResumeStore {
    private static final int MAGIC = 0x50524a31, HEADER = 20, RECORD = 60;
    private static final long QUEUE_BYTES = 64L << 20;
    private static final ReentrantLock[] LOCKS = new ReentrantLock[64];
    static { Arrays.setAll(LOCKS, ignored -> new ReentrantLock()); }
    private static final Executor WRITERS = Executors.newThreadPerTaskExecutor(
        Thread.ofVirtual().name("prp-file-commit-", 0).inheritInheritableThreadLocals(false).factory());

    private record Location(long offset, int length, long revision, long expires, int checksum) {}
    private record Write(String key, long revision, long expires, byte[] data, CompletableFuture<Boolean> result) {
        int size() { return RECORD + (data == null ? 0 : data.length); }
    }
    private final ArrayDeque<Write> pending = new ArrayDeque<>();
    private long queuedBytes;
    private boolean active;
    private final Path directory, journal, temporary;
    private final ReentrantLock local;
    private final Map<String, Location> index = new HashMap<>();
    private UUID generation;
    private long position, liveBytes, sweepAt;

    public FileResumeStore(Path directory) {
        try { this.directory = Files.createDirectories(directory).toRealPath(); }
        catch (IOException error) { throw new UncheckedIOException(error); }
        journal = this.directory.resolve("sessions.prj");
        temporary = this.directory.resolve("sessions.prj.tmp");
        local = LOCKS[Math.floorMod(this.directory.hashCode(), LOCKS.length)];
    }

    private static void validate(String key) {
        if (key.length() != 64 || !key.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f'))
            throw new IllegalArgumentException("Invalid PRS1 key.");
    }

    @Override public Snapshot load(String key, int maxBytes) {
        validate(key);
        return locked(false, file -> {
            Location row = index.get(key);
            if (row == null || row.expires <= System.currentTimeMillis()) return null;
            if (row.length > maxBytes) throw new IOException("Invalid PRS1 checkpoint size.");
            return new Snapshot(row.revision, payload(file, key, row));
        });
    }

    @Override public boolean compareAndSet(String key, long revision, long expiresAtMillis, byte[] bytes) {
        try { return compareAndSetAsync(key, revision, expiresAtMillis, bytes).join(); }
        catch (CompletionException e) {
            if (e.getCause() instanceof RuntimeException cause) throw cause;
            throw e;
        }
    }

    @Override public CompletableFuture<Boolean> compareAndSetAsync(String key, long revision, long expiresAtMillis, byte[] bytes) {
        validate(key);
        var result = new CompletableFuture<Boolean>();
        var write = new Write(key, revision, expiresAtMillis, bytes, result);
        synchronized (pending) {
            if (pending.size() >= 8192 || (bytes != null && bytes.length > QUEUE_BYTES - RECORD)
                    || queuedBytes + write.size() > QUEUE_BYTES)
                return CompletableFuture.failedFuture(new RejectedExecutionException("PRS1 file queue full"));
            pending.addLast(write);
            queuedBytes += write.size();
            if (!active) {
                active = true;
                WRITERS.execute(this::drain);
            }
        }
        return result;
    }

    private void drain() {
        var batch = new ArrayList<Write>(1024);
        while (true) {
            int size = 0;
            synchronized (pending) {
                if (pending.isEmpty()) { active = false; return; }
                while (!pending.isEmpty() && batch.size() < 1024 && size < (2 << 20)) {
                    Write write = pending.removeFirst();
                    queuedBytes -= write.size();
                    size += write.size();
                    batch.add(write);
                }
            }
            try {
                var buffer = ByteBuffer.allocate(size);
                var committed = new boolean[batch.size()];
                locked(false, file -> {
                    long now = System.currentTimeMillis();
                    for (int i = 0; i < batch.size(); i++) {
                        Write write = batch.get(i);
                        Location current = index.get(write.key);
                        long revision = current != null && current.expires > now ? current.revision : 0;
                        boolean expiredDelete = revision == 0 && current != null && write.data == null
                                && current.revision == write.revision;
                        if (!expiredDelete && (write.revision != revision || (revision == 0 && write.data == null))) continue;
                        long next = write.data == null ? 0 : Math.incrementExact(revision);
                        Location row = encode(buffer, position + buffer.position(), write.key, next, write.expires, write.data);
                        put(write.key, row);
                        committed[i] = !expiredDelete;
                    }
                    if (buffer.position() > 0) {
                        file.position(position);
                        writeAll(file, buffer.flip());
                        file.force(true);
                        position += buffer.limit();
                    }
                    return null;
                });
                // Complete outside the file lock. No successful future can precede force.
                for (int i = 0; i < batch.size(); i++) batch.get(i).result.complete(committed[i]);
            } catch (Throwable failure) {
                for (Write write : batch) write.result.completeExceptionally(failure);
            }
            batch.clear();
        }
    }

    public void purgeExpired() { locked(true, file -> null); }

    @FunctionalInterface
    private interface Operation<T> { T run(FileChannel file) throws IOException; }

    private <T> T locked(boolean purge, Operation<T> operation) {
        local.lock();
        try (var locks = FileChannel.open(directory.resolve("sessions.lock"), CREATE, WRITE);
             var ignored = locks.lock()) {
            if (Files.notExists(journal)) initialize();
            T result;
            boolean compact;
            try (var file = FileChannel.open(journal, READ, WRITE)) {
                refresh(file);
                result = operation.run(file);
                long now = System.currentTimeMillis();
                if (purge || now >= sweepAt) {
                    index.values().removeIf(row -> {
                        if (row.expires > now) return false;
                        liveBytes -= RECORD + row.length;
                        return true;
                    });
                    sweepAt = now + 30_000;
                }
                compact = purge || position > Math.max(96L << 20, 4 * liveBytes)
                    || index.isEmpty() && position > HEADER;
                if (compact) compact(file);
            }
            if (compact) replace();
            return result;
        } catch (IOException error) {
            generation = null;
            throw new UncheckedIOException(error);
        } catch (RuntimeException | Error error) {
            generation = null;
            throw error;
        } finally { local.unlock(); }
    }

    private static void writeAll(FileChannel file, ByteBuffer data) throws IOException {
        while (data.hasRemaining()) file.write(data);
    }

    private static void readAll(FileChannel file, ByteBuffer target, long offset) throws IOException {
        while (target.hasRemaining())
            if (file.read(target, offset + target.position()) < 0) throw new EOFException("Short PRS1 journal");
        target.flip();
    }

    private static Location encode(ByteBuffer target, long start, String key, long revision, long expires, byte[] bytes) {
        int length = bytes == null ? 0 : bytes.length;
        int at = target.position();
        target.putInt(length).putInt(~length).put(HexFormat.of().parseHex(key)).putLong(revision).putLong(expires);
        target.putInt(0);
        if (bytes != null) target.put(bytes);
        var crc = new CRC32C();
        crc.update(target.array(), at, RECORD - 4);
        if (bytes != null) crc.update(bytes);
        target.putInt(at + RECORD - 4, (int) crc.getValue());
        return new Location(start, length, revision, expires, (int) crc.getValue());
    }

    private void put(String key, Location row) {
        Location old = row.revision == 0 ? index.remove(key) : index.put(key, row);
        if (old != null) liveBytes -= RECORD + old.length;
        if (row.revision != 0) liveBytes += RECORD + row.length;
    }

    private void refresh(FileChannel file) throws IOException {
        var header = ByteBuffer.allocate(HEADER);
        readAll(file, header, 0);
        if (header.getInt() != MAGIC) throw new IOException("Invalid PRS1 journal");
        UUID current = new UUID(header.getLong(), header.getLong());
        long end = file.size();
        if (!current.equals(generation)) {
            index.clear();
            liveBytes = 0;
            position = HEADER;
            generation = current;
        }
        if (end < position) throw new IOException("PRS1 journal shrank without replacement");
        if (end == position) return;
        ByteBuffer record = ByteBuffer.allocate(RECORD);
        while (end - position >= RECORD) {
            readAll(file, record.clear(), position);
            int length = record.getInt();
            if (length < 0 || length > QUEUE_BYTES || record.getInt() != ~length)
                throw new IOException("Invalid PRS1 record size");
            if (end - position - RECORD < length) break;
            String key = HexFormat.of().formatHex(record.array(), 8, 40);
            record.position(40);
            Location row = new Location(position, length, record.getLong(), record.getLong(), record.getInt());
            if (row.revision < 0 || row.revision == 0 && length != 0)
                throw new IOException("Invalid PRS1 revision");
            // Validate metadata and the entire record, including tombstones, before trusting a new owner.
            verify(file, row, record.array(), null);
            put(key, row);
            position += RECORD + length;
        }
        if (end != position) {
            // A crash interrupted the last append before it could be acknowledged.
            file.truncate(position);
            file.force(true);
        }
    }

    private static void verify(FileChannel file, Location row, byte[] header, byte[] destination) throws IOException {
        var crc = new CRC32C();
        crc.update(header, 0, RECORD - 4);
        var buffer = destination != null ? ByteBuffer.wrap(destination) : ByteBuffer.allocate(Math.min(row.length, 16384));
        for (int at = 0; at < row.length; ) {
            buffer.clear().limit(Math.min(row.length - at, buffer.capacity()));
            readAll(file, buffer, row.offset + RECORD + at);
            at += buffer.remaining();
            crc.update(buffer);
        }
        if ((int) crc.getValue() != row.checksum) throw new IOException("Damaged PRS1 checkpoint");
    }

    private static byte[] payload(FileChannel file, String key, Location row) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(RECORD);
        readAll(file, header, row.offset);
        if (header.getInt() != row.length || header.getInt() != ~row.length
                || !key.equals(HexFormat.of().formatHex(header.array(), 8, 40))
                || header.getLong(40) != row.revision || header.getLong(48) != row.expires || header.getInt(56) != row.checksum)
            throw new IOException("Damaged PRS1 index");
        byte[] data = new byte[row.length];
        verify(file, row, header.array(), data);
        return data;
    }

    private FileChannel create(UUID id) throws IOException {
        var file = FileChannel.open(temporary, CREATE, TRUNCATE_EXISTING, WRITE);
        try {
            writeAll(file, ByteBuffer.allocate(HEADER).putInt(MAGIC)
                .putLong(id.getMostSignificantBits()).putLong(id.getLeastSignificantBits()).flip());
            return file;
        } catch (IOException error) { file.close(); throw error; }
    }

    private void replace() throws IOException {
        Files.move(temporary, journal, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }

    // Upgrade with all legacy writers stopped. Import before the first atomic publication.
    private void initialize() throws IOException {
        List<Path> legacy = new ArrayList<>();
        try (var output = create(UUID.randomUUID());
             var files = Files.newDirectoryStream(directory, "*.prs")) {
            for (Path file : files) {
                String name = file.getFileName().toString();
                if (!name.matches("[0-9a-f]{64}\\.prs")) continue;
                long size = Files.size(file) - HEADER;
                if (size < 0 || size > QUEUE_BYTES) throw new IOException("Invalid legacy PRS1 checkpoint size");
                try (var in = new DataInputStream(Files.newInputStream(file))) {
                    long expires = in.readLong(), revision = in.readLong();
                    int expected = in.readInt();
                    if (revision <= 0) throw new IOException("Invalid legacy PRS1 revision");
                    if (expires > System.currentTimeMillis()) {
                        byte[] bytes = new byte[(int) size];
                        in.readFully(bytes);
                        var crc = new CRC32C();
                        crc.update(bytes);
                        if (expected != (int) crc.getValue()) throw new IOException("Damaged legacy PRS1 checkpoint");
                        ByteBuffer record = ByteBuffer.allocate(RECORD + bytes.length);
                        encode(record, output.position(), name.substring(0, 64), revision, expires, bytes);
                        writeAll(output, record.flip());
                    }
                    legacy.add(file);
                }
            }
            output.force(true);
        }
        replace();
        for (Path file : legacy) Files.deleteIfExists(file);
    }

    private void compact(FileChannel source) throws IOException {
        UUID next = UUID.randomUUID();
        var updated = new HashMap<String, Location>();
        try (var target = create(next)) {
            var buffer = ByteBuffer.allocate(128 * 1024);
            for (var entry : index.entrySet()) {
                String key = entry.getKey();
                Location row = entry.getValue();
                byte[] data = payload(source, key, row);
                if (buffer.remaining() < RECORD + data.length) {
                    writeAll(target, buffer.flip());
                    buffer.clear();
                    if (buffer.capacity() < RECORD + data.length) buffer = ByteBuffer.allocate(RECORD + data.length);
                }
                updated.put(key, encode(buffer, target.position() + buffer.position(), key, row.revision, row.expires, data));
            }
            writeAll(target, buffer.flip());
            target.force(true);
            position = target.position();
        }
        index.clear();
        index.putAll(updated);
        generation = next;
        liveBytes = position - HEADER;
    }
}
