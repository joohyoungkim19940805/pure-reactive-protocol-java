package com.byeolnaerim.prp.transport;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Statement;
import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import java.util.function.IntPredicate;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Optional PostgreSQL adapter. Supply an auto-commit R2DBC pool with synchronous_commit enabled. */
public final class PostgresResumeStore implements ResumeStore.Reactive {
    private static final String NOW = "(extract(epoch from clock_timestamp()) * 1000)::bigint";
    private static final String LIVE = " WHERE id=$1 AND revision=$2 AND expires>" + NOW;
    private final ConnectionFactory connections;
    private final CheckpointWrites writes = new CheckpointWrites(16, 4, 512, this::commit);

    public PostgresResumeStore(ConnectionFactory connections) {
        this.connections = connections;
    }

    private <T> CompletionStage<T> execute(Function<Connection, Mono<T>> operation) {
        return Mono.usingWhen(connections.create(), operation, Connection::close).toFuture();
    }

    private static Mono<Long> rows(Statement query) {
        return Flux.from(query.execute()).concatMap(result -> result.getRowsUpdated()).single(0L);
    }

    public CompletionStage<Void> initialize() {
        return execute(c -> rows(c.createStatement("CREATE TABLE IF NOT EXISTS prp_sessions (" +
            "id text PRIMARY KEY, revision bigint NOT NULL, expires bigint NOT NULL, image bytea NOT NULL)"))
            .then(Mono.defer(() -> rows(c.createStatement(
                "CREATE INDEX IF NOT EXISTS prp_expiry ON prp_sessions(expires)")))).then());
    }

    public CompletionStage<Long> purgeExpired() {
        return execute(c -> rows(c.createStatement("DELETE FROM prp_sessions WHERE expires<=" + NOW)));
    }

    @Override public CompletionStage<Boolean> ownsRevisionAsync(String key, long revision, int maxBytes) {
        return execute(c -> Flux.from(c.createStatement("SELECT 1 FROM prp_sessions" + LIVE +
                " AND octet_length(image)<=$3").bind(0, key).bind(1, revision).bind(2, maxBytes).execute())
            .concatMap(r -> r.map((row, meta) -> true)).singleOrEmpty().defaultIfEmpty(false));
    }

    @Override public CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
        return execute(c -> Flux.from(c.createStatement("SELECT revision,image FROM prp_sessions WHERE id=$1 " +
                "AND expires>" + NOW + " AND octet_length(image)<=$2").bind(0, key).bind(1, maxBytes).execute())
            .concatMap(r -> r.map((row, meta) -> new Snapshot(row.get(0, Long.class), row.get(1, byte[].class))))
            .singleOrEmpty());
    }

    @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long revision, long expires, byte[] bytes) {
        if (bytes == null) return execute(c -> rows(c.createStatement("DELETE FROM prp_sessions" + LIVE)
            .bind(0, key).bind(1, revision)).map(n -> n == 1));
        if (revision == 0) return execute(c -> rows(c.createStatement(
                "INSERT INTO prp_sessions(id,revision,expires,image) VALUES($1,1,$2,$3) ON CONFLICT(id) DO UPDATE " +
                "SET revision=1,expires=excluded.expires,image=excluded.image WHERE prp_sessions.expires<=" + NOW)
            .bind(0, key).bind(1, expires).bind(2, bytes)).map(n -> n == 1));
        return writes.submit(key, revision, expires, bytes, false);
    }

    @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expires, byte[] delta) {
        return writes.submit(key, revision, expires, delta, true);
    }

    private CompletionStage<IntPredicate> commit(List<CheckpointWrites.Update> batch) {
        if (batch.size() == 1) {
            var u = batch.getFirst();
            return execute(c -> rows(c.createStatement("UPDATE prp_sessions SET revision=revision+1, expires=$3, image=" +
                    (u.append() ? "image || $4::bytea" : "$4") + LIVE)
                .bind(0, u.key()).bind(1, u.revision()).bind(2, u.expires()).bind(3, u.bytes()))
                .map(n -> i -> n == 1));
        }
        // Use a fixed statement shape. The R2DBC driver binds byte[] as bytea,
        // so send one binary payload with one-based byte ranges for each row.
        int count = batch.size();
        var keys = new String[count];
        var revisions = new Long[count];
        var expirations = new Long[count];
        var offsets = new Integer[count];
        var lengths = new Integer[count];
        var append = new Boolean[count];
        byte[] payload = new byte[batch.stream().mapToInt(u -> u.bytes().length).sum()];
        int offset = 0;
        for (int i = 0; i < count; i++) {
            var u = batch.get(i);
            keys[i] = u.key();
            revisions[i] = u.revision();
            expirations[i] = u.expires();
            offsets[i] = offset + 1;
            lengths[i] = u.bytes().length;
            append[i] = u.append();
            System.arraycopy(u.bytes(), 0, payload, offset, lengths[i]);
            offset += lengths[i];
        }
        return execute(c -> Flux.from(c.createStatement("""
                UPDATE prp_sessions s SET revision=s.revision+1, expires=u.expiry,
                    image=(CASE WHEN u.append THEN s.image ELSE ''::bytea END) || substr($7::bytea,u.pos,u.len)
                FROM unnest($1::text[],$2::bigint[],$3::bigint[],$4::integer[],$5::integer[],$6::boolean[])
                    AS u(id,rev,expiry,pos,len,append)
                WHERE s.id=u.id AND s.revision=u.rev AND s.expires>""" + NOW + " RETURNING s.id")
            .bind(0, keys).bind(1, revisions).bind(2, expirations).bind(3, offsets)
            .bind(4, lengths).bind(5, append).bind(6, payload).execute())
            .concatMap(r -> r.map((row, meta) -> row.get(0, String.class)))
            .collect(HashSet<String>::new, HashSet::add)
            .map(updated -> i -> updated.contains(keys[i])));
    }
}
