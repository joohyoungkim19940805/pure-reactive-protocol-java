package com.byeolnaerim.prp.transport;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.IntPredicate;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CheckpointWritesTest {
    private record Group(List<CheckpointWrites.Update> updates, CompletableFuture<IntPredicate> gate) {}
    private final LinkedBlockingQueue<Group> groups = new LinkedBlockingQueue<>();
    private final CheckpointWrites writes = new CheckpointWrites(4, 4, 512, updates -> {
        var gate = new CompletableFuture<IntPredicate>();
        groups.add(new Group(updates, gate));
        return gate;
    });

    private CompletableFuture<Boolean> submit(int key) {
        return writes.submit(String.valueOf(key), 1, 10000, new byte[]{1}, true).toCompletableFuture();
    }

    private List<Group> occupyWorkers() throws InterruptedException {
        var held = new ArrayList<Group>();
        for (int i = 0; i < 4; i++) {
            submit(-100 - i);
            held.add(next());
        }
        return held;
    }

    private Group next() throws InterruptedException {
        var group = groups.poll(3, TimeUnit.SECONDS);
        assertNotNull(group);
        return group;
    }

    @Test void stalledWritesCollectBoundedGroupsAndKeepPerKeyResults() throws Exception {
        var waiting = new ArrayList<CompletableFuture<Boolean>>();
        var held = occupyWorkers();
        for (int i = 0; i < 516; i++) waiting.add(submit(i));
        var duplicate = submit(515);
        assertTrue(groups.isEmpty());
        assertTrue(waiting.stream().noneMatch(CompletableFuture::isDone));
        held.removeFirst().gate.complete(i -> true);
        var burst = next();
        assertEquals(512, burst.updates.size());
        burst.gate.complete(i -> {
            if (i == 2) throw new IllegalStateException("invalid document");
            return i != 1;
        });
        assertTrue(waiting.get(0).get(2, TimeUnit.SECONDS));
        assertFalse(waiting.get(1).get(2, TimeUnit.SECONDS));
        assertThrows(ExecutionException.class, () -> waiting.get(2).get(2, TimeUnit.SECONDS));
        assertTrue(waiting.get(511).get(2, TimeUnit.SECONDS));
        var tail = next();
        assertEquals(4, tail.updates.size());
        tail.gate.complete(i -> true);
        var last = next();
        assertEquals("515", last.updates.getFirst().key());
        assertEquals(1, last.updates.size());
        last.gate.complete(i -> false);
        assertFalse(duplicate.get(2, TimeUnit.SECONDS));
        held.forEach(group -> group.gate.complete(i -> true));
    }

    @Test void slowDocumentWritesCanOverlapWithoutGrowingIndividualGroups() throws Exception {
        var documents = new CheckpointWrites(1, 2, 64, updates -> {
            var gate = new CompletableFuture<IntPredicate>();
            groups.add(new Group(updates, gate));
            return gate;
        });
        var first = documents.submit("first", 1, 10000, new byte[1], false);
        var stalled = next();
        for (int i = 0; i < 130; i++) documents.submit(String.valueOf(i), 1, 10000, new byte[1], true);
        assertTrue(groups.isEmpty());
        CompletableFuture.delayedExecutor(60, TimeUnit.MILLISECONDS).execute(() -> stalled.gate.complete(i -> true));
        assertTrue(first.toCompletableFuture().get(3, TimeUnit.SECONDS));
        var a = next();
        var last = documents.submit("last", 1, 10000, new byte[1], false);
        var b = next();
        assertEquals(64, a.updates.size());
        assertEquals(64, b.updates.size());
        assertTrue(groups.isEmpty());
        b.gate.complete(i -> true);
        var tail = next();
        assertEquals(3, tail.updates.size());
        tail.gate.complete(i -> true);
        a.gate.complete(i -> true);
        assertTrue(last.toCompletableFuture().get(3, TimeUnit.SECONDS));
    }

    @Test void uncertainCommitFailsOnlyItsGroupWithoutRetryAndQueueRejectsOverflow() throws Exception {
        var held = occupyWorkers();
        var first = submit(4);
        for (int i = 1; i < 8192; i++) submit(i + 4);
        var rejected = assertThrows(ExecutionException.class, () -> submit(-1).get(2, TimeUnit.SECONDS));
        assertInstanceOf(RejectedExecutionException.class, rejected.getCause());
        held.removeFirst().gate.complete(i -> true);
        var error = new IllegalStateException("unknown outcome");
        next().gate.completeExceptionally(error);
        assertSame(error, assertThrows(ExecutionException.class, () -> first.get(2, TimeUnit.SECONDS)).getCause());
        for (int i = 1; i < 16; i++) {
            var group = next();
            assertEquals(String.valueOf(4 + i * 512), group.updates.getFirst().key());
            group.gate.complete(k -> true);
        }
        held.forEach(group -> group.gate.complete(i -> true));
    }
}
