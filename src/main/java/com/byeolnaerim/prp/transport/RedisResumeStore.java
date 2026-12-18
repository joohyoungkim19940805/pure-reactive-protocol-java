package com.byeolnaerim.prp.transport;

import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/** Optional Lettuce adapter for a durable Redis primary. The caller owns the connection. */
public final class RedisResumeStore implements ResumeStore.Reactive {
    // A single expiring string holds a big-endian revision and the PRS1 image.
    // Compare raw bytes so a Lua number never rounds a 64-bit revision.
    private static final String READ = """
        local size = redis.call('STRLEN', KEYS[1])
        if size < 8 or size - 8 > tonumber(ARGV[1]) then return false end
        if ARGV[2] then return redis.call('GETRANGE', KEYS[1], 0, 7) end
        return redis.call('GET', KEYS[1])
        """;
    private static final String WRITE = """
        local function apply(key, offset)
            if redis.call('GETRANGE', key, 0, 7) ~= ARGV[offset+1] then return '0' end
            local nextRevision = ARGV[offset+2]
            if nextRevision == '' then
                redis.call('DEL', key)
            else
                if ARGV[offset+5] == 'A' then
                    redis.call('APPEND', key, ARGV[offset+4])
                    redis.call('SETRANGE', key, 0, nextRevision)
                else
                    redis.call('SET', key, nextRevision .. ARGV[offset+4])
                end
                redis.call('PEXPIREAT', key, ARGV[offset+3])
            end
            return '1'
        end
        local results = {}
        for i, key in ipairs(KEYS) do
            local _, result = pcall(apply, key, (i-1)*5)
            results[i] = tostring(result)
        end
        return results
        """;
    private static final byte[] EMPTY = new byte[0], APPEND = {'A'};
    private static final int MAX_BATCH = 4096, BATCH_BYTES = 4 << 20;
    private record Write(String key, byte[] expected, byte[] next, byte[] expiry, byte[] data, byte[] mode,
                         CompletableFuture<Boolean> result) {
        void complete(byte[] status) {
            if (status.length == 1 && (status[0] == '0' || status[0] == '1'))
                result.complete(status[0] == '1');
            else result.completeExceptionally(new IllegalStateException(new String(status, StandardCharsets.UTF_8)));
        }
    }
    private final ArrayDeque<Write> pending = new ArrayDeque<>();
    private long queuedBytes;
    private boolean writing;
    private final RedisAsyncCommands<String, byte[]> commands;
    private final String writeDigest;

    private RedisResumeStore(RedisAsyncCommands<String, byte[]> commands) {
        this.commands = commands;
        writeDigest = commands.digest(WRITE);
    }

    /** Check the primary's persistence settings before accepting sessions. Requires CONFIG GET. */
    public static CompletionStage<RedisResumeStore> open(StatefulRedisConnection<String, byte[]> connection) {
        var commands = connection.async();
        return commands.configGet("appendonly", "appendfsync", "no-appendfsync-on-rewrite", "maxmemory-policy")
            .thenApply(config -> {
                if (!"yes".equals(config.get("appendonly")) || !"always".equals(config.get("appendfsync"))
                        || !"no".equals(config.get("no-appendfsync-on-rewrite"))
                        || !"noeviction".equals(config.get("maxmemory-policy")))
                    throw new IllegalStateException("PRS1 requires AOF, appendfsync always including rewrites and noeviction");
                return new RedisResumeStore(commands);
            });
    }

    private static String[] keys(String key) {
        return new String[]{"prp:resume:" + key};
    }

    private static byte[] revision(long value) {
        return ByteBuffer.allocate(Long.BYTES).putLong(value).array();
    }

    private static byte[] decimal(long value) {
        return Long.toString(value).getBytes(StandardCharsets.US_ASCII);
    }

    @Override public CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
        return commands.<byte[]>eval(READ, ScriptOutputType.VALUE, keys(key), decimal(maxBytes))
            .thenApply(raw -> raw == null ? null : new Snapshot(ByteBuffer.wrap(raw).getLong(),
                Arrays.copyOfRange(raw, Long.BYTES, raw.length)));
    }

    @Override public CompletionStage<Boolean> ownsRevisionAsync(String key, long revision, int maxBytes) {
        return commands.<byte[]>eval(READ, ScriptOutputType.VALUE, keys(key), decimal(maxBytes), EMPTY)
            .thenApply(raw -> raw != null && ByteBuffer.wrap(raw).getLong() == revision);
    }

    private CompletionStage<Boolean> write(String key, long revision, long expires, byte[] data, byte[] mode) {
        var write = new Write("prp:resume:" + key, revision == 0 ? EMPTY : revision(revision),
            data == null ? EMPTY : revision(Math.incrementExact(revision)), decimal(expires),
            data == null ? EMPTY : data, mode, new CompletableFuture<>());
        synchronized (pending) {
            if (pending.size() >= 8192 || queuedBytes + write.data.length > (64L << 20))
                return CompletableFuture.failedFuture(new RejectedExecutionException("PRS1 Redis queue full"));
            pending.addLast(write);
            queuedBytes += write.data.length;
            if (writing) return write.result();
            writing = true;
        }
        drain();
        return write.result();
    }

    // Start immediately when idle. While the primary fsyncs, concurrent sessions
    // accumulate for the next script instead of queuing separate socket reads.
    private void drain() {
        List<Write> batch;
        synchronized (pending) {
            if (pending.isEmpty()) {
                writing = false;
                return;
            }
            batch = new ArrayList<>(Math.min(pending.size(), MAX_BATCH));
            int bytes = 0;
            do {
                Write write = pending.removeFirst();
                bytes += write.data.length;
                batch.add(write);
            } while (!pending.isEmpty() && batch.size() < MAX_BATCH && bytes + pending.getFirst().data.length <= BATCH_BYTES);
            queuedBytes -= bytes;
        }
        var keys = new String[batch.size()];
        var args = new byte[batch.size() * 5][];
        for (int i = 0; i < batch.size(); i++) {
            Write write = batch.get(i);
            keys[i] = write.key;
            args[i * 5] = write.expected;
            args[i * 5 + 1] = write.next;
            args[i * 5 + 2] = write.expiry;
            args[i * 5 + 3] = write.data;
            args[i * 5 + 4] = write.mode;
        }
        long started = System.nanoTime();
        CompletionStage<List<byte[]>> sent;
        try {
            // NOSCRIPT guarantees no mutation ran. Never retry an ambiguous write failure.
            sent = commands.<List<byte[]>>evalsha(writeDigest, ScriptOutputType.MULTI, keys, args)
                .exceptionallyCompose(error -> error instanceof RedisNoScriptException
                    ? commands.<List<byte[]>>eval(WRITE, ScriptOutputType.MULTI, keys, args)
                    : CompletableFuture.failedFuture(error));
        } catch (RuntimeException error) {
            sent = CompletableFuture.failedFuture(error);
        }
        sent.whenCompleteAsync((results, error) -> {
            try {
                if (error != null) batch.forEach(write -> write.result.completeExceptionally(error));
                else {
                    if (results.size() != batch.size()) throw new IllegalStateException("Invalid Redis checkpoint response");
                    for (int i = 0; i < batch.size(); i++) batch.get(i).complete(results.get(i));
                }
            } catch (RuntimeException failure) {
                batch.forEach(write -> write.result.completeExceptionally(failure));
            } finally {
                // After a slow flush, let the resumed session loops submit dependent writes
                // before taking the next batch. Otherwise they can miss an entire fsync.
                if (System.nanoTime() - started >= TimeUnit.MILLISECONDS.toNanos(50))
                    CompletableFuture.delayedExecutor(5, TimeUnit.MILLISECONDS).execute(this::drain);
                else drain();
            }
        });
    }

    @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long revision, long expires, byte[] bytes) {
        if (bytes == null && revision <= 0) return CompletableFuture.completedFuture(false);
        return write(key, revision, expires, bytes, EMPTY);
    }

    @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expires, byte[] delta) {
        if (revision <= 0) return CompletableFuture.completedFuture(false);
        return write(key, revision, expires, java.util.Objects.requireNonNull(delta), APPEND);
    }
}
