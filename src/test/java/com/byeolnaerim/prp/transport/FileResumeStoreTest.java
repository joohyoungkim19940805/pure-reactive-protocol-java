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
        Path file = dir.resolve(key + ".prs");
        byte[] bytes = Files.readAllBytes(file);
        bytes[bytes.length - 1] ^= 1;
        Files.write(file, bytes);
        assertThrows(UncheckedIOException.class, () -> store.load(key, 8));
        assertThrows(IllegalArgumentException.class, () -> store.load("../other", 8));
    }
}
