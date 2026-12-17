package com.byeolnaerim.prp.transport;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.CRC32C;

/** Reference store for a private shared directory with cross-process file locks and atomic rename. */
public final class FileResumeStore implements ResumeStore {
    private static final int HEADER = 20;
    private static final ReentrantLock[] STRIPES = new ReentrantLock[256];
    static {
        for (int i = 0; i < STRIPES.length; i++) STRIPES[i] = new ReentrantLock();
    }
    private final Path directory;
    private final AtomicLong nextSweep = new AtomicLong();

    public FileResumeStore(Path directory) {
        try { this.directory = Files.createDirectories(directory).toRealPath(); }
        catch (IOException error) { throw new UncheckedIOException(error); }
    }

    @FunctionalInterface
    private interface Operation<T> { T run(Path path, long revision) throws IOException; }

    private <T> T locked(String key, Operation<T> operation) {
        if (key.length() != 64 || !key.chars().allMatch(c -> c >= '0' && c <= '9' || c >= 'a' && c <= 'f'))
            throw new IllegalArgumentException("Invalid PRS1 key.");
        String prefix = key.substring(0, 2);
        var stripe = STRIPES[Integer.parseInt(prefix, 16)];
        stripe.lock();
        try (var channel = FileChannel.open(directory.resolve(prefix + ".lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             var lock = channel.lock()) {
            Path path = directory.resolve(key + ".prs");
            long revision = 0;
            if (Files.exists(path)) {
                try (var input = new java.io.DataInputStream(Files.newInputStream(path))) {
                    long expires = input.readLong();
                    long stored = input.readLong();
                    if (stored <= 0) throw new IOException("Invalid PRS1 revision.");
                    if (expires > System.currentTimeMillis()) revision = stored;
                }
                if (revision == 0) Files.delete(path);
            }
            return operation.run(path, revision);
        } catch (IOException error) {
            throw new UncheckedIOException(error);
        } finally { stripe.unlock(); }
    }

    @Override public Snapshot load(String key, int maxBytes) {
        return locked(key, (path, revision) -> {
            if (revision == 0) return null;
            long size = Files.size(path) - HEADER;
            if (size < 0 || size > maxBytes) throw new IOException("Invalid PRS1 checkpoint size.");
            try (var input = new java.io.DataInputStream(Files.newInputStream(path))) {
                input.skipNBytes(16);
                int expected = input.readInt();
                byte[] bytes = new byte[(int) size];
                input.readFully(bytes);
                CRC32C crc = new CRC32C();
                crc.update(bytes);
                if (expected != (int) crc.getValue()) throw new IOException("Damaged PRS1 checkpoint.");
                return new Snapshot(revision, bytes);
            }
        });
    }

    @Override public boolean compareAndSet(String key, long revision, long expiresAtMillis, byte[] bytes) {
        sweepIfDue();
        return locked(key, (path, current) -> {
            if (current != revision) return false;
            if (bytes == null) return Files.deleteIfExists(path);
            CRC32C crc = new CRC32C();
            crc.update(bytes);
            var header = ByteBuffer.allocate(HEADER).putLong(expiresAtMillis).putLong(Math.incrementExact(revision))
                .putInt((int) crc.getValue()).flip();
            Path temp = directory.resolve(key + ".tmp");
            try {
                try (var output = FileChannel.open(temp, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                    var payload = ByteBuffer.wrap(bytes);
                    while (header.hasRemaining()) output.write(header);
                    while (payload.hasRemaining()) output.write(payload);
                    output.force(true);
                }
                Files.move(temp, path, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally { Files.deleteIfExists(temp); }
            return true;
        });
    }

    /** May also be invoked by a maintenance job while the service is idle. */
    public void purgeExpired() {
        try (var files = Files.newDirectoryStream(directory, entry -> entry.getFileName().toString().matches("[0-9a-f]{64}\\.(prs|tmp)"))) {
            for (Path path : files) {
                String key = path.getFileName().toString().substring(0, 64);
                locked(key, (file, revision) -> Files.deleteIfExists(directory.resolve(key + ".tmp")));
            }
        } catch (IOException error) { throw new UncheckedIOException(error); }
    }

    private void sweepIfDue() {
        long now = System.currentTimeMillis(), due = nextSweep.get();
        if (now >= due && nextSweep.compareAndSet(due, now + 60_000)) {
            Thread.startVirtualThread(this::purgeExpired);
        }
    }
}
