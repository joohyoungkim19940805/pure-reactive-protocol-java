package com.byeolnaerim.prp.transport;

import com.mongodb.MongoWriteException;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.reactivestreams.client.MongoCollection;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import org.bson.Document;
import org.bson.types.Binary;
import reactor.core.publisher.Mono;

import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Updates.*;

/** Optional MongoDB Reactive Streams adapter. The caller owns the client and collection. */
public final class MongoResumeStore implements ResumeStore.Reactive {
    // Leave room for BSON metadata, keys and the bounded array of changes.
    public static final int MAX_BYTES = 15 * 1024 * 1024;
    private final MongoCollection<Document> sessions;

    public MongoResumeStore(MongoCollection<Document> sessions) {
        this.sessions = sessions.withWriteConcern(WriteConcern.MAJORITY.withJournal(true))
            .withReadPreference(ReadPreference.primary());
    }

    public CompletionStage<Void> initialize() {
        return Mono.from(sessions.createIndex(new Document("expires", 1),
                new IndexOptions().expireAfter(0L, TimeUnit.SECONDS))).then().toFuture();
    }

    @Override public CompletionStage<Boolean> ownsRevisionAsync(String key, long revision, int maxBytes) {
        return Mono.from(sessions.find(and(eq("_id", key), eq("revision", revision), gt("expires", new Date()),
                lte("size", Math.min(maxBytes, MAX_BYTES)))).projection(new Document("_id", 1)).first())
            .hasElement().toFuture();
    }

    @Override public CompletionStage<Snapshot> loadAsync(String key, int maxBytes) {
        return Mono.from(sessions.find(and(eq("_id", key), gt("expires", new Date()),
            lte("size", Math.min(maxBytes, MAX_BYTES)))).first()).map(row -> {
                byte[] bytes = new byte[row.getInteger("size")];
                int offset = 0;
                for (Binary part : row.getList("parts", Binary.class)) {
                    byte[] data = part.getData();
                    System.arraycopy(data, 0, bytes, offset, data.length);
                    offset += data.length;
                }
                if (offset != bytes.length) throw new IllegalStateException("Invalid PRS1 image length");
                return new Snapshot(row.getLong("revision"), bytes);
            }).toFuture();
    }

    @Override public CompletionStage<Boolean> compareAndSetAsync(String key, long revision, long expires, byte[] bytes) {
        var now = new Date();
        var live = and(eq("_id", key), eq("revision", revision), gt("expires", now));
        if (bytes == null)
            return Mono.from(sessions.deleteOne(live)).map(result -> result.getDeletedCount() == 1).toFuture();
        if (bytes.length > MAX_BYTES) return Mono.<Boolean>error(new IllegalArgumentException("PRS1 image too large")).toFuture();
        var filter = revision == 0 ? and(eq("_id", key), lte("expires", now)) : live;
        var changes = combine(set("revision", Math.incrementExact(revision)), set("expires", new Date(expires)),
            set("size", bytes.length), set("parts", List.of(new Binary(bytes))));
        return Mono.from(sessions.updateOne(filter, changes, new UpdateOptions().upsert(revision == 0)))
            .map(result -> result.getMatchedCount() == 1 || result.getUpsertedId() != null)
            .onErrorResume(MongoWriteException.class, e -> revision == 0 && e.getCode() == 11000
                ? Mono.just(false) : Mono.error(e)).toFuture();
    }

    @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expires, byte[] delta) {
        var filter = and(eq("_id", key), eq("revision", revision), gt("expires", new Date()),
            lte("size", MAX_BYTES - delta.length));
        return Mono.from(sessions.updateOne(filter, combine(set("revision", Math.incrementExact(revision)),
                set("expires", new Date(expires)), inc("size", delta.length), push("parts", new Binary(delta)))))
            .map(result -> result.getMatchedCount() == 1).toFuture();
    }
}
