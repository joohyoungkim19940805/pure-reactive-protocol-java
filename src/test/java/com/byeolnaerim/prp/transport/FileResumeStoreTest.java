package com.byeolnaerim.prp.transport;

import static org.junit.jupiter.api.Assertions.*;

import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class FileResumeStoreTest {
    @Test void competingOwnersCannotOverwriteOrRetireOneAnother(@TempDir Path dir) throws Exception {
        String key = "a".repeat(64);
        long expiry = System.currentTimeMillis() + 30_000;
        var a = new FileResumeStore(dir);
        var b = new FileResumeStore(dir);
        assertTrue(a.compareAndSet(key, 0, expiry, new byte[]{1}));
        assertEquals(1, b.load(key, 8).revision());
        var start = new CountDownLatch(1);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var one = workers.submit(() -> { start.await(); return a.compareAndSet(key, 1, expiry, new byte[]{2}); });
            var two = workers.submit(() -> { start.await(); return b.compareAndSet(key, 1, expiry, new byte[]{3}); });
            start.countDown();
            assertNotEquals(one.get(), two.get());
            assertFalse(b.compareAndSet(key, 1, 0, null));
            assertArrayEquals(new byte[]{(byte) (one.get() ? 2 : 3)}, a.load(key, 8).bytes());
        }
        assertTrue(b.compareAndSet(key, 2, 0, null));
        assertNull(a.load(key, 8));
    }

    @Test void expiryCorruptionAndBoundsFailClosed(@TempDir Path dir) throws Exception {
        var store = new FileResumeStore(dir);
        String key = "b".repeat(64);
        assertTrue(store.compareAndSet(key, 0, 1, new byte[]{1}));
        assertNull(store.load(key, 8));
        assertFalse(store.compareAndSet(key, 1, Long.MAX_VALUE, new byte[]{2}));
        assertTrue(store.compareAndSet(key, 0, Long.MAX_VALUE, new byte[]{3, 4}));
        assertThrows(UncheckedIOException.class, () -> store.load(key, 1));
        Path file = dir.resolve("sessions.prj");
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length - 1] ^= 1;
        Files.write(file, bytes);
        assertThrows(UncheckedIOException.class, () -> store.load(key, 8));
        assertThrows(IllegalArgumentException.class, () -> store.load("../other", 8));
    }

    @Test void replayAcrossInstancesCompactionAndPartialAppend(@TempDir Path dir) throws Exception {
        var a = new FileResumeStore(dir);
        var b = new FileResumeStore(dir);
        String key = "f".repeat(64);
        assertTrue(a.compareAndSet(key, 0, Long.MAX_VALUE, new byte[]{1}));
        assertEquals(1, b.load(key, 4).revision());
        assertTrue(b.compareAndSet(key, 1, Long.MAX_VALUE, new byte[]{2}));
        b.purgeExpired();
        assertEquals(2, a.load(key, 4).revision());
        Path log = dir.resolve("sessions.prj");
        long before = Files.size(log);
        Files.write(log, new byte[45], java.nio.file.StandardOpenOption.APPEND);
        assertArrayEquals(new byte[]{2}, new FileResumeStore(dir).load(key, 4).bytes());
        assertEquals(before, Files.size(log));
        assertTrue(a.compareAndSet(key, 2, 0, null));
        assertNull(b.load(key, 4));
    }

    @Test void upgradesOriginalChecksummedFileAndPreservesFencing(@TempDir Path dir) throws Exception {
        String key = "a".repeat(64);
        byte[] data = new byte[]{4, 5};
        var crc = new java.util.zip.CRC32C();
        crc.update(data);
        Files.write(dir.resolve(key + ".prs"), java.nio.ByteBuffer.allocate(22).putLong(Long.MAX_VALUE)
            .putLong(17).putInt((int) crc.getValue()).put(data).array());
        var store = new FileResumeStore(dir);
        assertEquals(17, store.load(key, 2).revision());
        assertArrayEquals(data, new FileResumeStore(dir).load(key, 2).bytes());
        assertFalse(store.compareAndSet(key, 16, Long.MAX_VALUE, new byte[]{6}));
        assertTrue(store.compareAndSet(key, 17, Long.MAX_VALUE, new byte[]{7}));
    }

    @Test void groupedCommitsSerializeSameRevisionAndSurviveReopen(@TempDir Path dir) throws Exception {
        var store = new FileResumeStore(dir);
        var futures = java.util.stream.IntStream.range(0, 3000).mapToObj(i ->
            store.compareAndSetAsync("%064x".formatted(i), 0, Long.MAX_VALUE, new byte[]{(byte) i})).toList();
        for (var result : futures) assertTrue(result.get(20, java.util.concurrent.TimeUnit.SECONDS));
        String key = "0".repeat(64);
        var first = store.compareAndSetAsync(key, 1, Long.MAX_VALUE, new byte[]{9});
        var second = store.compareAndSetAsync(key, 1, Long.MAX_VALUE, new byte[]{10});
        assertTrue(first.get());
        assertFalse(second.get());
        var reopened = new FileResumeStore(dir);
        assertArrayEquals(new byte[]{9}, reopened.load(key, 1).bytes());
        assertArrayEquals(new byte[]{(byte) 2999}, reopened.load("%064x".formatted(2999), 1).bytes());
    }

    @Test void appendsAreFencedBoundedAndSurviveCompaction(@TempDir Path dir) throws Exception {
        var first = new FileResumeStore(dir);
        var second = new FileResumeStore(dir);
        String key = "1".repeat(64);
        assertTrue(first.compareAndSet(key, 0, Long.MAX_VALUE, new byte[]{1}));
        assertTrue(second.appendAsync(key, 1, Long.MAX_VALUE, new byte[]{2,3}).get());
        assertFalse(first.appendAsync(key, 1, Long.MAX_VALUE, new byte[]{4}).get());
        assertTrue(first.appendAsync(key, 2, Long.MAX_VALUE, new byte[]{4}).get());
        assertArrayEquals(new byte[]{1,2,3,4}, second.loadAsync(key, 4).toCompletableFuture().get().bytes());
        assertThrows(UncheckedIOException.class, () -> second.load(key, 3));
        second.purgeExpired();
        assertArrayEquals(new byte[]{1,2,3,4}, first.load(key, 4).bytes());
        assertTrue(first.compareAndSet(key, 3, Long.MAX_VALUE, new byte[]{5}));
        assertArrayEquals(new byte[]{5}, second.load(key, 1).bytes());
        assertTrue(second.compareAndSet(key, 4, 0, null));
        assertFalse(first.appendAsync(key, 4, Long.MAX_VALUE, new byte[]{6}).get());
    }
}
