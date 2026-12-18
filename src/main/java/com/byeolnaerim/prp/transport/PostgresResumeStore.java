package com.byeolnaerim.prp.transport;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.Statement;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

/** Optional PostgreSQL adapter. Supply an auto-commit R2DBC pool with synchronous_commit enabled. */
public final class PostgresResumeStore implements ResumeStore.Reactive {
    private static final String NOW = "(extract(epoch from clock_timestamp()) * 1000)::bigint";
    private static final String LIVE = " WHERE id=$1 AND revision=$2 AND expires>" + NOW;
    private final ConnectionFactory connections;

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
        return update(key, revision, expires, bytes, false);
    }

    @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expires, byte[] delta) {
        return update(key, revision, expires, delta, true);
    }

    private CompletionStage<Boolean> update(String key, long revision, long expires, byte[] bytes, boolean append) {
        return execute(c -> rows(c.createStatement("UPDATE prp_sessions SET revision=revision+1, expires=$3, image=" +
                (append ? "image || $4::bytea" : "$4") + LIVE)
            .bind(0, key).bind(1, revision).bind(2, expires).bind(3, bytes)).map(n -> n == 1));
    }
}
