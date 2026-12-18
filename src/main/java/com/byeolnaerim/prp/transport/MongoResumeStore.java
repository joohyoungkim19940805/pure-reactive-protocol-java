package com.byeolnaerim.prp.transport;

import com.mongodb.ClientBulkWriteException;
import com.mongodb.MongoNamespace;
import com.mongodb.MongoWriteException;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.model.IndexOptions;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.model.bulk.ClientBulkWriteOptions;
import com.mongodb.client.model.bulk.ClientBulkWriteResult;
import com.mongodb.client.model.bulk.ClientNamespacedWriteModel;
import com.mongodb.reactivestreams.client.MongoCluster;
import com.mongodb.reactivestreams.client.MongoCollection;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.bson.types.Binary;
import reactor.core.publisher.Mono;

import static com.mongodb.client.model.Filters.*;
import static com.mongodb.client.model.Updates.*;

/** Optional MongoDB Reactive Streams adapter. The caller owns the client and collection. */
public final class MongoResumeStore implements ResumeStore.Reactive {
    // Leave room for BSON metadata, keys and the bounded array of changes.
    public static final int MAX_BYTES = 15 * 1024 * 1024;
    private final MongoCollection<Document> sessions;

    private static final WriteConcern DURABLE = WriteConcern.MAJORITY.withJournal(true);
    private final CheckpointWrites writes;

    public MongoResumeStore(MongoCollection<Document> sessions) {
        this(sessions, null);
    }

    /** MongoDB 8+ client bulk writes report the matched count of each revision independently. */
    public static MongoResumeStore batched(MongoCluster cluster, MongoNamespace namespace) {
        return new MongoResumeStore(cluster.getDatabase(namespace.getDatabaseName())
            .getCollection(namespace.getCollectionName()), cluster.withWriteConcern(DURABLE));
    }

    private MongoResumeStore(MongoCollection<Document> sessions, MongoCluster cluster) {
        this.sessions = sessions.withWriteConcern(DURABLE).withReadPreference(ReadPreference.primary());
        // A bulk result waits for the last document. Keep batches short and allow
        // more independent batches to drain the queue after a journal stall.
        writes = cluster == null ? null : new CheckpointWrites(8, 24, 64, batch -> commit(cluster, batch));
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
        if (bytes == null)
            return Mono.from(sessions.deleteOne(filter(key, revision, 0))).map(result -> result.getDeletedCount() == 1).toFuture();
        if (bytes.length > MAX_BYTES) return Mono.<Boolean>error(new IllegalArgumentException("PRS1 image too large")).toFuture();
        if (writes != null && revision > 0) return writes.submit(key, revision, expires, bytes, false);
        var filter = revision == 0 ? and(eq("_id", key), lte("expires", new Date())) : filter(key, revision, 0);
        var changes = change(revision, expires, bytes, false);
        return Mono.from(sessions.updateOne(filter, changes, new UpdateOptions().upsert(revision == 0)))
            .map(result -> result.getMatchedCount() == 1 || result.getUpsertedId() != null)
            .onErrorResume(MongoWriteException.class, e -> revision == 0 && e.getCode() == 11000
                ? Mono.just(false) : Mono.error(e)).toFuture();
    }

    @Override public CompletionStage<Boolean> appendAsync(String key, long revision, long expires, byte[] delta) {
        if (delta.length > MAX_BYTES) return CompletableFuture.completedFuture(false);
        if (writes != null) return writes.submit(key, revision, expires, delta, true);
        return Mono.from(sessions.updateOne(filter(key, revision, delta.length),
                change(revision, expires, delta, true)))
            .map(result -> result.getMatchedCount() == 1).toFuture();
    }

    private static Bson filter(String key, long revision, int extra) {
        var live = and(eq("_id", key), eq("revision", revision), gt("expires", new Date()));
        return extra == 0 ? live : and(live, lte("size", MAX_BYTES - extra));
    }

    private static Bson change(long revision, long expires, byte[] bytes, boolean append) {
        return combine(set("revision", Math.incrementExact(revision)), set("expires", new Date(expires)),
            append ? inc("size", bytes.length) : set("size", bytes.length),
            append ? push("parts", new Binary(bytes)) : set("parts", List.of(new Binary(bytes))));
    }

    private CompletionStage<IntPredicate> commit(MongoCluster cluster, List<CheckpointWrites.Update> batch) {
        if (batch.size() == 1) {
            var u = batch.getFirst();
            return Mono.from(sessions.updateOne(filter(u.key(), u.revision(), u.append() ? u.bytes().length : 0),
                    change(u.revision(), u.expires(), u.bytes(), u.append())))
                .<IntPredicate>map(result -> i -> result.getMatchedCount() == 1).toFuture();
        }
        var models = new ArrayList<ClientNamespacedWriteModel>(batch.size());
        for (var u : batch) {
            var filter = filter(u.key(), u.revision(), u.append() ? u.bytes().length : 0);
            var change = change(u.revision(), u.expires(), u.bytes(), u.append());
            models.add(ClientNamespacedWriteModel.updateOne(sessions.getNamespace(), filter, change));
        }
        var options = ClientBulkWriteOptions.clientBulkWriteOptions().ordered(false).verboseResults(true);
        return Mono.from(cluster.bulkWrite(models, options))
            .map(result -> matches(result, null))
            .onErrorResume(ClientBulkWriteException.class, error -> {
                // Do not infer success for any key when the durable acknowledgement is uncertain.
                if (error.getCause() != null || !error.getWriteConcernErrors().isEmpty() || error.getPartialResult().isEmpty())
                    return Mono.error(error);
                return Mono.just(matches(error.getPartialResult().get(), error));
            }).toFuture();
    }

    private static IntPredicate matches(ClientBulkWriteResult result, ClientBulkWriteException error) {
        var updates = result.getVerboseResults().orElseThrow().getUpdateResults();
        return i -> {
            if (error != null && error.getWriteErrors().containsKey(i)) throw error;
            var update = updates.get(i);
            if (update == null) throw new IllegalStateException("Missing MongoDB checkpoint result");
            return update.getMatchedCount() == 1;
        };
    }
}
