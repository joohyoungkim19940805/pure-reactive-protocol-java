package com.byeolnaerim.prp.transport;

import io.lettuce.core.RedisNoScriptException;
import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.api.StatefulRedisConnection;
import io.lettuce.core.api.async.RedisAsyncCommands;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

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
        local key = KEYS[1]
        if redis.call('GETRANGE', key, 0, 7) ~= ARGV[1] then return 0 end
        if not ARGV[2] then return redis.call('DEL', key) end
        if ARGV[5] then
            redis.call('APPEND', key, ARGV[4])
            redis.call('SETRANGE', key, 0, ARGV[2])
        else
            redis.call('SET', key, ARGV[2] .. ARGV[4])
        end
        redis.call('PEXPIREAT', key, ARGV[3])
        return 1
        """;
    private static final byte[] EMPTY = new byte[0];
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

    private CompletionStage<Boolean> write(String key, byte[]... args) {
        var keys = keys(key);
        // NOSCRIPT guarantees no mutation ran. Never retry an ambiguous write failure.
        return commands.<Long>evalsha(writeDigest, ScriptOutputType.INTEGER, keys, args)
            .exceptionallyCompose(error -> error instanceof RedisNoScriptException
                ? commands.<Long>eval(WRITE, ScriptOutputType.INTEGER, keys, args)
                : CompletableFuture.failedFuture(error))
            .thenApply(n -> n == 1);
    }

    @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long revision, long expires, byte[] bytes) {
        if (bytes == null) {
            if (revision <= 0) return CompletableFuture.completedFuture(false);
            return write(key, revision(revision));
        }
        return write(key, revision == 0 ? EMPTY : revision(revision), revision(Math.incrementExact(revision)),
            decimal(expires), bytes);
    }

    @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expires, byte[] delta) {
        if (revision <= 0) return CompletableFuture.completedFuture(false);
        return write(key, revision(revision), revision(Math.incrementExact(revision)), decimal(expires), delta, EMPTY);
    }
}
